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
- Pre-vote rejections carry the candidate's hypothetical term, not the voter's, so a stale pre-candidate learns of newer terms only from heartbeats or real votes. Liveness only; revisit with replication.
- A follower keeps refusing pre-votes until its own timer fires, so failover after a leader crash can take up to about two timeouts. Not measured yet; the benchmark item will measure failover.
- The simulator crashes only between steps, so persist-before-send ordering is guarded by unit tests, not by simulation. Crash-at-any-point arrives with the Durability item.
