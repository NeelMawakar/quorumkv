# quorumkv

A distributed key-value database in Go that stays correct while its servers crash, stall and lose contact with each other. It implements the Raft consensus algorithm from scratch, and a simulator that tries to break it.

**Status:** early. The consensus core elects leaders (randomized timeouts, pre-vote, heartbeats); a deterministic simulator (`internal/sim`) can already replay faulty runs exactly; leader election with pre-vote and log replication (with Raft's safety properties checked after every simulated step) work under simulated faults; a checksummed write-ahead log (`internal/wal`) recovers from torn writes and from crashes between any two actions; a replicated key-value state machine (`internal/kv`) applies retried commands exactly once; a linearizability checker (`internal/lin`) validates client histories from random simulations and catches planted bugs; snapshots (log compaction and transfer) work under simulated crashes; the cluster can add or remove one server at a time while it runs (membership), checked in the simulator; servers now talk over TCP and serve clients (`internal/server`, `internal/wire`, `internal/client`); a command-line tool starts local clusters and a test kills real server processes while clients run, then checks what they saw for linearizability; a browser replay viewer draws any simulated run as a timeline (`quorumkv replay`); `quorumkv bench` measures throughput, latency and failover time of a real local cluster. Version 1 of the roadmap is complete; Version 2 has started with fast reads: ReadIndex and leader leases (no log entry per `Get`), checked in a simulator with drifting clocks. [ROADMAP.md](ROADMAP.md) tracks progress.

## The problem

Keeping several servers in agreement is easy until one fails at the wrong moment. The worst bugs need an exact sequence of crashes and delayed messages, so they almost never show up in ordinary tests and can't be reproduced when they do.

## Design

```
client -> leader -> replicated log (Raft) -> majority on disk -> state machine -> reply
              \-> followers

simulator: one seed -> virtual clock, network and disks -> crashes, partitions, delays -> checks -> replay
```

- **Raft from the paper** by Ongaro and Ousterhout: elections, log replication, snapshots and membership changes.
- **Deterministic simulation:** the consensus core does no I/O and reads no clock. A single seed decides every delay, crash and partition, so any failure replays exactly.
- **Linearizability checker:** recorded client histories are checked to behave like one single, correct machine.
- **Planted bugs:** known mistakes are switched on deliberately to prove that the simulator catches them.
- **Visual replay:** a browser timeline shows elections, messages and crashes step by step.

Stack: Go, with a replay viewer in one self-contained HTML file (plain JavaScript, no build step, no dependencies).

## Simulator

`internal/sim` runs a cluster on a virtual clock. One seed decides message delay, loss, duplication and the fault schedule; crashes keep a server's simulated disk (term, vote and log) and lose its in-flight messages; partitions drop messages between groups. Every event is traced, and `World.Digest()` hashes the trace: equal digests mean identical runs. The simulated disk is a byte file in WAL format. Writes sit in an unsynced buffer; the simulator syncs before every message leaves a server and at the end of a step. A crash keeps only a random prefix of unsynced bytes, sometimes with garbled last bytes (a partly written sector). `Options.CrashRate` and `Options.CrashAt` crash a server before any individual action, so a crash can fall between a log write and the acknowledgement that depends on it.

### Write-ahead log

`internal/wal` stores `PersistState` and `AppendLog` actions as records of `length, CRC-32C of the length, CRC-32C of the body, kind, payload` after a versioned header. Recovery replays records; a cut-off or checksum-failing record at the very end is a torn write and is dropped (and truncated away before new appends). If a valid record exists anywhere after the bad one, a crash cannot be the cause (assuming a sync batch reaches disk in order), so recovery reports `ErrCorrupt` instead of silently losing entries. `wal.File` fsyncs the directory on creation and refuses further use after any write or sync error. `wal.Open` gives the same behaviour on a real file; the real cluster item will use it. `go test ./internal/wal` cuts a valid log at every byte offset and flips every byte, and `go test ./internal/wal -fuzz FuzzRecover` fuzzes recovery.

### Safety checks

`sim.Safety` runs after every simulated step and checks the five properties of Raft's figure 3: election safety, leader append-only, log matching, leader completeness and state machine safety. `go test ./internal/sim` runs 60 seeds of five servers under 10% message loss, duplication, partitions, crashes and restarts while clients keep proposing, then requires every server to converge to the same log. The checker is itself tested on hand-built violating snapshots.

### Snapshots

The state machine, not Raft, decides when to snapshot: it hands the node a `raft.Compact{Index, Data}` event once it has applied that far, and the node drops the log through `Index` and asks the environment to save the snapshot (`SaveSnapshot`). The log remembers the term of the last dropped entry so the next one can still be checked. A leader whose follower needs entries it no longer has sends the whole snapshot in one `InstallSnapshot` message (paper figure 13, without chunking), at most once per election timeout; the follower saves it, tells its state machine to load it (`RestoreSnapshot`), and keeps its own log suffix only if it holds the snapshot's last entry with the same term. In the write-ahead log a snapshot is one record; recovery drops the entries it covers, and `wal.File.Compact` rewrites the file into a minimal image through a temporary file and a rename. `kv.Machine.Snapshot` writes keys, values, the session table (so retries stay exactly-once after a restore) and the applied index in a canonical encoding that `Restore` checks strictly (`go test ./internal/kv -fuzz FuzzRestore`).

The simulator checks them three ways: its built-in state machine hashes every applied entry and every snapshot must carry the hash that all servers computed at that index; the safety checker works on logs that start after a snapshot; and `internal/kvsim` restarts servers from snapshots with fresh state machines while clients retry. `go test ./internal/sim -run Snapshot -v` and `go test ./internal/kvsim -run Snapshot -v` print how many snapshots were taken and installed. Not done: chunked transfer (a snapshot is one message, so it must fit in memory), and session expiry (the session table still grows with every client ever seen; it is now included in each snapshot).

### Membership

A change adds or removes exactly one server (Ongaro's thesis, chapter 4). The leader appends a configuration entry (`Entry.Conf`, the full new list) and `ChangeConfig{Peers}` is the event that asks for it; `Node.CheckChange` says why a request would be refused. The configuration lives only in the log: a server uses the newest configuration entry it holds, committed or not, so it falls back if that entry is truncated, and a snapshot carries the configuration (`Snapshot.Conf`) because the entries that set it are compacted away. Safety rests on two rules the leader enforces: one change in flight at a time, and no change until the leader has committed an entry of its own term. A leader that removes itself keeps leading, without counting itself toward any majority, until the change commits, then steps down. A server outside the configuration never campaigns, and vote requests from one are ignored without even moving the term. A new server starts with `Config{Peers: <current members>, Join: true}`: it stays quiet until its log or a snapshot says it is a member. `go test ./internal/raft -run 'Config|Member|Change|Join|Removed'` covers the rules; `go test ./internal/sim -run Member` adds simulated clusters (`TestRandomMembershipChangesUnderFaults`: 40 seeds, a pool of 7 servers starting as 3, random adds and removes while messages are lost, duplicated and partitioned and servers crash mid-step). The WAL format is now version 2 (configurations); version 1 files are refused. Not done: a new server is a voter as soon as the entry is appended, so adding one that is far behind can stall commits until it catches up (the thesis suggests a non-voting catch-up phase first); the real-cluster item decides how operators order that.

### Servers over TCP

`internal/server` is the environment the pure core was written for. One goroutine owns the Raft node, the write-ahead log and the key-value machine; connection goroutines only pass it events, so there are no locks around Raft state. It carries out actions in the order the core returned them and fsyncs the log before anything that depends on it leaves: a message to a peer, applying an entry, answering a client. A server that cannot write or sync its log stops instead of answering. `internal/wire` is the hand-written byte format (4-byte length, type byte, big-endian fields; strict decoding, fuzzed with `go test ./internal/wire -fuzz FuzzDecodeMessage`; a snapshot travels as one frame of at most 64 MiB). Peer messages go over one connection per peer, redialled on error; when the peer is down or the queue is full messages are dropped, which Raft tolerates. A follower answers a client with the leader's address, and `internal/client` follows it, retrying the same command number until it commits, so a retry after a lost reply runs once. On Unix the data directory is locked with `flock`, so a second server on it fails to start, and the lock disappears when a process dies, even by `kill -9` (other systems get no lock; run one server per directory). An Append batch stops at 8 MiB of entry data (always sending at least one entry) so it fits the 64 MiB frame limit; a single command is under about 3 MiB. A client given a fixed `Options.ID` must not reuse sequence numbers across restarts: the server would return the earlier command's stored reply, so only random IDs (the default) are safe for new sessions. The log file is rewritten once it passes `CompactBytes` after a snapshot. `go test -race ./internal/server` starts real servers on loopback with real files and covers elections, redirects, retried commands, leader failure and restart, a whole-cluster restart, snapshot catch-up of a lagging follower, log compaction and garbage input.

Not done here: authentication or encryption (anyone who can reach a port can send commands or fake a peer), changing membership over the network, and clock-free lease alternatives: lease reads are off unless `-clock-drift` is given, and their safety rests on that number being true.

### Running a cluster

```
go build -o quorumkv ./cmd/quorumkv
./quorumkv cluster -n 3 -base-port 7001          # three servers on 127.0.0.1:7001-7003, data in a temp dir
# in another terminal:
S=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
./quorumkv put -servers $S color blue
./quorumkv get -servers $S color                 # prints blue
./quorumkv cas -servers $S color blue green      # exit status 3 if the key held something else
# back in the cluster terminal, type:  kill 1   (SIGKILL), then  start 1,  list,  quit
```

`quorumkv server -id 1 -peers 1=host:port,2=host:port,3=host:port -data DIR` runs one server by hand. `get`, `delete` and `cas` exit with status 3 when the answer is "no such key" or "not swapped", and 1 on errors such as a timeout. Commands to a cluster with no leader retry until `-timeout` (10 s).

`go test ./cmd/quorumkv` builds the binary and runs real processes: a command-line session with a server killed and restarted, and `TestKillingServersKeepsHistoryLinearizable`, which runs 4 clients doing get, put, delete and compare-and-swap on 3 keys for 12 seconds while a supervisor SIGKILLs and restarts one random server at a time (a majority always stays up), then feeds the recorded history to the same checker as the simulator (`lin.Check` with `kvsim.Model`). The test prints the number of kills and operations. One run (`go test -race -count=1 -v ./cmd/quorumkv`, 4-core Intel Xeon @ 2.30GHz, Go 1.27.5, 2026-12-23) had 11 kills, 27360 completed operations, 0 unresolved, linearizable. The test is skipped with `-short`. It shows that this scenario passed, not that the server is correct under every fault: it only kills processes, it never partitions the network or corrupts the disk (the simulator does that).

### Benchmarks

```
go build -o quorumkv ./cmd/quorumkv
./quorumkv bench                                  # about 45 s: 3 server processes, then 5 leader kills
./quorumkv bench -tick 10ms -clients 1 -duration 1s -failovers 8   # faster elections
```

`quorumkv bench` starts real server processes on loopback with real files (the same ones `cluster` starts), drives them with the client library, and prints Markdown: the machine, then a throughput table, then failover times. Flags: `-n`, `-dir` (put the data on the disk you want to measure; the fsync cost is the disk's), `-tick`, `-duration`, `-clients`, `-value-size`, `-failovers` (0 skips), `-base-port`. The code is `internal/bench`; `go test ./internal/bench` and `go test ./cmd/quorumkv -run Bench` check the measuring code against fake servers whose behaviour is known (a server that answers after exactly 200 ms must be measured as about 200 ms), but those tests do not produce the numbers below.

**Throughput and latency.** Each client is one session issuing one `Put` of 128 bytes at a time to its own key, starting the next when the last committed (a closed loop), for 5 s, after one warm-up put per client. Latency is per command, from send to commit, including client retries. Every put goes through the log, so one commit means a majority has fsynced it.

**Failover.** A prober client writes continuously, retrying every 10 ms at most. Each round the benchmark takes the address of the server that last answered (the leader), sends it SIGKILL, waits until the process is gone, and records the time until a command *sent after that* commits (so a reply already on its way from the dying leader cannot count). It then restarts the server and waits 2 s. The figure includes the election and the new leader's first commit; it leaves out the few milliseconds the kill itself takes.

Results, `./quorumkv bench` on 2026-12-24 (Intel Xeon @ 2.10GHz as reported by /proc/cpuinfo that day, 4 logical CPUs, linux/amd64, Go 1.27.5, ext4 on a virtual disk in a cloud container, 3 servers and all clients on the same machine, tick 50 ms so elections wait 500 ms to 1 s):

| clients | commits/s | p50 | p95 | p99 | max | errors |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1581 | 0.57 ms | 1.01 ms | 1.85 ms | 5.71 ms | 0 |
| 4 | 3391 | 1.06 ms | 2.09 ms | 3.27 ms | 31.61 ms | 0 |
| 16 | 3670 | 4.06 ms | 6.95 ms | 9.29 ms | 32.99 ms | 0 |
| 64 | 3130 | 19.74 ms | 26.63 ms | 30.90 ms | 34.75 ms | 0 |

Failover with that tick, 5 rounds: 742, 640, 806, 766, 773 ms (median 766 ms). With `-tick 10ms` (elections wait 100 to 200 ms), 8 rounds: 192, 204, 152, 193, 181, 150, 148, 171 ms (median 176 ms, the mean of the two middle values).

What these show and do not show:
- Throughput stops growing at about 3,400 to 3,700 commits/s and then falls a little at 64 clients (3,130), where latency is mostly queueing: 64 clients at ~3,100/s is about 20 ms each, as Little's law predicts. I did not profile where the ceiling comes from. The server runs Raft, the log and the state machine in one goroutine and does one fsync per batch (see docs/DECISIONS.md), and the clients share four CPUs with three servers, so both could matter. Nothing here separates the two.
- The disk is a virtual one whose fsync is fast (single-client p50 is 0.57 ms for a quorum commit). On a physical disk or network volume the latencies will be different, usually higher; run it with `-dir` on the disk you care about.
- Failover tracks the election timeout: every measurement lies within the range of timeouts plus about 100 ms (148 to 204 ms against 100 to 200 ms; 640 to 806 ms against 500 to 1000 ms). The extra is detecting the dead leader, the vote round trip, and the new leader's first commit. A follower's timer runs from its last heartbeat, not from the kill, so failover can come in somewhat under the shortest timeout. Shorter ticks recover faster but risk needless elections on a loaded machine.
- With the client's default back-off (doubling to 300 ms), the first version of this benchmark measured 616 to 1903 ms at tick 50 ms and clustered at multiples of about 320 ms at tick 10 ms: the client was sleeping through recovery. `client.Options.MaxBackoff` now exists for this, and the prober sets it to 10 ms. Applications that need fast recovery can do the same.
- These are single runs on a shared cloud machine, so differences of 10 to 20 percent between runs are noise. There is no comparison with etcd, Consul or another system: that would need their own setups, and none was run.
- Failed commands (none occurred) would appear in the errors column but not in the percentiles.
- Only process crashes (SIGKILL) are measured, one server at a time, in a three-server cluster with no network partitions.

### Replay viewer

```
go run ./cmd/quorumkv replay -seed 5 -bug early-ack -out run.html   # then open run.html in a browser
```

`quorumkv replay` runs one key-value simulation (`internal/kvsim`, the same one the tests use) with the structured timeline switched on and writes one HTML file: no server, no network, no build. Flags: `-seed`, `-servers`, `-clients`, `-ops`, `-faults` (default on), `-snapshot-every`, `-bug` (a planted bug, so you can watch the checkers catch it) and `-out` (`-` for standard output). The same flags give the same bytes. The page shows one lane per server, coloured by role and labelled with the term; each message is a line from its send time to its arrival time; lost messages, messages cut by a partition and messages that arrive at a crashed server end in a cross; crashes and restarts are triangles; partitions are shaded bands. Below the controls: play, step to the previous or next event, a time slider, zoom (wheel) and pan (drag), filters for heartbeats, elections, snapshots and replies, and a table of every server's role, term, commit index, log length and leader at the cursor. Click an event in the list to jump to it. The header says whether the run passed its checks (linearizability, Raft safety, replies, state convergence) and prints the failure when one did not.

How it works: with `sim.Options.Timeline` the world records structured events beside its text trace and a frame of every server's state whenever any of it changes. Recording only reads state, never draws random numbers, and the trace digest is unchanged (`TestTimelineDoesNotChangeTheRun`, `TestRecordingDoesNotChangeTheRun`). Tests also check that every delivery, network loss, partition cut, crash, restart, partition and heal in the text trace has a matching timeline event (arrivals at crashed servers appear only in the timeline), that frames follow the live nodes, and that the page's embedded JSON parses and cannot close its own script tag. The drawing code itself is checked by hand in a headless browser (a screenshot of a passing seed and of a failing planted-bug seed, no console errors, 2026-12-23), not by an automated test; the Go tests cannot run JavaScript. Limits: one run per file (a long run with many messages makes a few hundred kilobytes of data), the timeline shows consensus-level events and not individual key-value operations, and the viewer has not been tried on a phone.

### Key-value store

`internal/kv` is the state machine on top of the log: `Get`, `Put`, `Delete` and `CAS` (compare-and-swap, optionally "only if absent"). Commands are encoded into log entries; every server applies the same entries in the same order and so reaches the same state. A client that hears nothing must retry, and a retry can land in the log twice, so each command carries `(client, seq)` and the machine keeps the last `seq` and reply per client: a repeat returns the stored reply and changes nothing. A server answers `Get` with ReadIndex: it asks the Raft core to confirm leadership with one heartbeat round and answers from its state machine, without a log entry (`Config.LogReads` restores the old logged reads). With `quorumkv server -clock-drift 0.1` (the largest fraction by which two servers' clocks may differ in speed) the leader answers from a lease with no messages at all while a majority has answered a heartbeat within the lease; without that flag leases are off. See [docs/DECISIONS.md](docs/DECISIONS.md). `go test ./internal/kv` covers the encoding and edge cases (empty value versus missing key, stale and malformed commands, no aliasing of caller bytes); retries under faults are tested in `internal/kvsim`. There is no network server yet; that is the real-cluster item.

### Linearizability checking

`internal/lin` decides whether a history of overlapping operations could have come from one correct sequential store, in which an operation that finished before another began comes first (Herlihy and Wing, 1990). It is the Wing and Gong search with Lowe's memoisation of (operations placed, state), run per key since linearizability is local. Operations whose reply never came are optional. It is tested on hand-made histories and against exhaustive search on 4000 random small ones.

`internal/kvsim` runs a five-server cluster with four retrying clients on two keys, crashes (half of them kill a current leader), partitions and 10% message loss, and records what clients saw. Clients may send to any server that thinks it leads, including a stale one. Results below: command `QUORUMKV_SEEDS=1000 go test -count=1 -v ./internal/kvsim`, 4-core Intel Xeon @ 2.30GHz, Go 1.27.5, 2026-12-22 (this takes about 14 minutes; the default `go test` uses 60 seeds, a third of that under `-race`).

| Run | Result |
|---|---|
| Correct cluster, no faults | 1000 of 1000 histories linearizable |
| Correct cluster, faults | 1000 of 1000 linearizable (1378 duplicate log entries suppressed by sessions) |
| Planted bug: state machine re-runs retries | history not linearizable in 429 of 1000 |
| Planted bug: reads answered locally, off the log | not linearizable in 969 of 1000 |
| Planted bug: leader answers a ReadIndex Get without confirming leadership (`go test ./internal/kvsim -run UnconfirmedReads -v`, 80 seeds, 2026-12-31) | not linearizable in 16 of 80 |
| Planted bug: lease as long as the election timeout, clocks 60% apart (`go test ./internal/kvsim -run LeaseThatTrusts -v`, 60 seeds, 2026-12-31) | not linearizable in 8 of 60 |
| Correct lease sized by `raft.LeaseFor`, same clocks (`-run LeaseReadsAreLinearizable -v`, 60 seeds, 2026-12-31) | 60 of 60 linearizable; 4601 Gets from a lease, 143 after a round |
| Planted bug: Put acknowledged before replication | not linearizable in 112 of 1000 |
| Planted bug: log not synced before acknowledging | not linearizable in 34 of 1000; some check (mostly Raft's safety checker) failed in 303 |

So a bug that only loses an acknowledged write is found in about one run in nine, and the bug set is small: passing says the histories were linearizable, not that every interleaving is. Different configurations per bug are in `kvsim_test.go`.

## Develop

```
go vet ./...
go test -race -count=1 ./...
```

Needs Go 1.22 or newer. CI runs the same commands plus a `gofmt` check. Design choices are recorded in [docs/DECISIONS.md](docs/DECISIONS.md).
