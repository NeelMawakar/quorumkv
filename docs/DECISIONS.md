# Design decisions

## The core is a pure state machine
`raft.Node.Step(Event) []Action` does no I/O, reads no clock and draws no random numbers. Time is a `Tick` event and randomness (election timeouts) will be injected by the caller. Trade-off: every side effect, including writing durable state, must be spelled out as an `Action`, which is more ceremony than calling a disk directly. In return the simulator can replay any run exactly from one seed and run thousands of simulated clusters per second.

## Durable state is an ordered action
`PersistState` appears before any `Send` that depends on it in the same result, and the environment must execute actions in order. A vote is therefore never announced before it is on disk, which Raft requires for safety.

## Pre-vote messages never touch term or vote
A pre-vote carries the term a server *would* use. Handling it must not change real state, otherwise a partitioned server could still disrupt a stable cluster (Ongaro's thesis, section 9.6).

## Simulator: one queue ordered by (time, sequence number)
Every tick and message is an item in a single priority queue; ties on time are broken by a monotonically increasing sequence number, so order never depends on map iteration or the heap's internals. Ticks are ordinary queue items, which keeps one source of ordering. Trade-off: a tick per server per time unit makes long idle runs cost events, accepted for simplicity.

## Simulator: faults decided at send time, partitions at delivery time
Loss, duplication and delay are drawn from the seeded generator when a message is sent. Partitions are checked when a message would be delivered, so a partition also destroys messages already in flight, as a cut cable would. Crashes bump a per-server incarnation number so stale events for the old process are discarded rather than delivered to the restarted one.

## Pre-vote before every election
A server whose timer fires first asks peers whether they would vote, without changing its own term. Peers refuse while they have heard from a leader within their election timeout. A server cut off from the cluster therefore never inflates its term, and rejoining does not depose a healthy leader; a test that isolates a server for 500 ticks shows its term stays put (with pre-vote removed the same test sees the term climb to 39). Trade-off: one extra message round before a real election, so failover is slightly slower.

## Randomness is injected, grants are counted per peer
`Config.Rand` supplies the election-timeout jitter, so the core stays free of hidden randomness. Votes are kept in a set keyed by peer, so a duplicated reply cannot count twice.

## Election safety is checked after every simulated step
`sim.ElectionSafety` records the leader of each term as it appears and fails on a second one. Over 300 seeds with 10% loss, 5% duplication, random partitions, crashes and restarts it holds, and every healed cluster ends with exactly one leader. To check the checker, I temporarily (one-off manual mutations, not reproducible from the repo) removed the one-vote-per-term rule (caught at seed 2) and removed pre-vote (caught by the isolation test); both changes were reverted.

## Known limits (from review)
- Pre-vote rejections carry the candidate's hypothetical term, not the voter's, so a stale pre-candidate learns of newer terms only from heartbeats or real votes. Liveness only; still open.
- A follower keeps refusing pre-votes until its own timer fires, so failover after a leader crash can take up to about two timeouts. Not measured yet; the benchmark item will measure failover.
- The simulator crashes only between steps, so persist-before-send ordering is guarded by unit tests, not by simulation. Crash-at-any-point arrives with the Durability item.

## Replication: follower rules that tolerate reordered and duplicated messages
The network may reorder and duplicate messages, so a follower never truncates just because an `Append` arrives: it skips entries that already match (same index and term) and truncates only at the first real conflict. It reports `MatchIndex = PrevLogIndex + len(Entries)`, the most that message proves, and caps its commit index at that same value, because entries beyond it may be a stale tail from an old leader. On the leader, a rejection moves `nextIndex` back to the follower's hint but never below `matchIndex+1`, so a delayed rejection cannot undo progress. Trade-off: a follower with a long stale tail keeps it until a conflicting entry arrives; that is allowed by the paper and harmless.

## Replication: a no-op on every election, and counting only current-term entries
A leader commits an index only if a majority stores it *and* the entry is from the leader's own term (paper section 5.4.2, figure 8). To commit older entries promptly, every new leader appends an empty entry (`Data == nil`) in its term. Client commands with empty data are normalised to `[]byte{}` so they are not mistaken for it. Trade-off: one extra log entry per election, which the state machine must ignore.

## Replication: log writes are actions, and the simulated disk copies them
`AppendLog{After, Entries}` ("drop everything after `After`, then append") is ordered before the `Send` that acknowledges it, exactly like `PersistState`. The simulator's disk keeps its own copy and a restarted server gets a clone, so no memory is shared between a node and its "disk". Until the Durability item the disk is whole-or-nothing; crashes only happen between steps.

## Replication: fast backtracking
A rejection carries a hint: the follower's log length + 1 if it is too short, otherwise the first index of the conflicting term (Ongaro's thesis, section 3.5 optimisation). Trade-off: slightly more code than decrementing one at a time; a follower that is far behind catches up in one round trip per conflicting term, not per entry.

## Replication: what the simulation does and does not prove
Over 60 seeds of five servers with loss, duplication, partitions, crashes and concurrent proposals, no safety property was violated and all servers converged (command: `go test -race ./internal/sim -run ReplicationSafety -v`). To check the checker, I temporarily (manual, not reproducible from the repo) (a) let a leader commit old-term entries by counting replicas and (b) removed the cap on a follower's commit index: the random simulation did **not** notice either, because they need a specific rare interleaving, so those two are guarded by unit tests (`TestLeaderDoesNotCommitOldTermEntryByCounting`, `TestCommitIsCappedAtLastNewEntry`) that fail under the mutations. Removing the skip-matching-entries rule (always truncate) was caught by the convergence check, not by a safety property. The linearizability item adds a stronger end-to-end check.

## Replication: review findings fixed
An independent review found: a follower's commit index could move backwards on a stale message (now monotonic, with a test and a checker rule); a duplicated rejection or acknowledgement pushed `nextIndex` back or caused a resend (replies now echo `PrevLogIndex`; only the rejection of the outstanding request counts, and an acknowledgement that teaches nothing is ignored); entry bytes were shared between the caller, log, messages and disk (now copied at each boundary; the earlier aliasing test was vacuous and now mutates bytes). The checker also gained commit-index monotonicity and "applied entries are exactly the committed prefix". Not changed: the simulator's disk write copies the log tail on each write, which is slow but correct.

## Durability: write-ahead log format and recovery rule
Records are `length | CRC(length) | CRC(body) | kind | payload`. The separate length checksum matters: with one checksum over the body only, a flipped bit in a length field in the middle of the file looks like a torn record, and truncating there silently deletes every acknowledged record after it (found in review, now tested at every byte). Rule: a bad record with no valid record anywhere after it is a torn tail and is dropped; with one after it, it is corruption and the server refuses to start. Trade-off: the scan costs time only on the bad path. Assumptions, stated in the package doc: a sync batch reaches disk in order, and no client command contains a whole valid record that a torn tail could expose; if either fails the result is refusal to start (unavailable but safe), never silent loss.

## Durability: sync before send, crashes before any action
The simulator makes writes durable before any `Send` leaves and at the end of a step, so the only unsynced bytes are those of the step in progress. A crash keeps a random prefix of them, sometimes with garbled last bytes. `TestEveryCrashPoint` crashes each of servers 1 to 3 before each of its actions (267 crash points in one scripted seed) and `TestSafeUnderCrashesAtRandomPoints` crashes at random across 60 seeds. Known gap from review: at a given crash point the disk keeps a *random* prefix, so the states "everything synced" and "nothing kept" are not each forced; it also models no reordering of unsynced writes within a batch. The planted no-sync bug (`Options.NoSync`) is flagged by the safety checker itself in 22 of 60 seeds (command: `go test ./internal/sim -run Skipping -v`; the same seeds pass with syncing on), so the other 38 simply did not lose an acknowledged entry.

## Key-value store: sessions, reads through the log, unbounded session table
Exactly-once comes from client sessions (Ongaro's thesis, section 6.3), not from the log: Raft may hold the same command twice, and the machine, which is deterministic, drops the repeat and returns the stored reply. A client may have one outstanding command and must keep `seq` on retries. A `seq` older than the latest gets `Stale`; one that skips ahead is accepted. Reads are replicated like writes. Trade-off: every read costs a log round trip and a log entry, but it is linearizable with no leader-lease or clock assumptions, and the linearizability checker can then treat reads and writes alike. The faster ReadIndex path (thesis section 6.4) could come later. The session table never shrinks, so memory grows with the number of clients ever seen; expiry needs a deterministic rule (for example, based on log index) and is left to the snapshot item, which has to persist sessions anyway. Malformed entries are skipped identically on every replica rather than crashing them. What the simulation checks: replies match a per-client sequential model, all servers agree on the reply at each log index, and with deduplication switched off (manual mutation, not in the repo) the test fails.

## Linearizability: what is checked, and how the bugs are planted
Histories use a logical stamp per call and per observed reply (not the simulator clock), so order is strict and a client's own operations never tie. A reply is stamped when the harness sees it, possibly a tick after it committed: this only widens the interval, so it can hide a violation but never invent one. The search is exponential in the worst case (16 concurrent identical writes cost 2^16 states, tested), so it has a step limit and reports "undecided" instead of hanging; no run reached it. Only two keys are used so operations overlap on a key. Planted bugs live in the harness (`kvsim.Bug`) and one flag on the state machine (`NoSessions`), never in the Raft core. Honest limits: the no-sync bug is found by the linearizability check in only 34 of 1000 runs, because Raft's own safety checker fires first in most; the early-ack bug needed a one-key, high-fault configuration to be found at a useful rate (one in nine). A review found two minor gaps, fixed: the model ignored `Stale`/`Invalid` replies, and an operation whose reply arrived in the final catch-up was recorded as pending.
