# quorumkv

A distributed key-value database in Go that stays correct while its servers crash, stall and lose contact with each other. It implements the Raft consensus algorithm from scratch, and a simulator that tries to break it.

**Status:** early. The consensus core elects leaders (randomized timeouts, pre-vote, heartbeats); a deterministic simulator (`internal/sim`) can already replay faulty runs exactly; leader election with pre-vote and log replication (with Raft's safety properties checked after every simulated step) work under simulated faults; a checksummed write-ahead log (`internal/wal`) recovers from torn writes and from crashes between any two actions; a replicated key-value state machine (`internal/kv`) applies retried commands exactly once; the linearizability checker is next. [ROADMAP.md](ROADMAP.md) tracks progress.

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

Stack: Go, with a small TypeScript replay viewer.

## Simulator

`internal/sim` runs a cluster on a virtual clock. One seed decides message delay, loss, duplication and the fault schedule; crashes keep a server's simulated disk (term, vote and log) and lose its in-flight messages; partitions drop messages between groups. Every event is traced, and `World.Digest()` hashes the trace: equal digests mean identical runs. The simulated disk is a byte file in WAL format. Writes sit in an unsynced buffer; the simulator syncs before every message leaves a server and at the end of a step. A crash keeps only a random prefix of unsynced bytes, sometimes with garbled last bytes (a partly written sector). `Options.CrashRate` and `Options.CrashAt` crash a server before any individual action, so a crash can fall between a log write and the acknowledgement that depends on it.

### Write-ahead log

`internal/wal` stores `PersistState` and `AppendLog` actions as records of `length, CRC-32C of the length, CRC-32C of the body, kind, payload` after a versioned header. Recovery replays records; a cut-off or checksum-failing record at the very end is a torn write and is dropped (and truncated away before new appends). If a valid record exists anywhere after the bad one, a crash cannot be the cause (assuming a sync batch reaches disk in order), so recovery reports `ErrCorrupt` instead of silently losing entries. `wal.File` fsyncs the directory on creation and refuses further use after any write or sync error. `wal.Open` gives the same behaviour on a real file; the real cluster item will use it. `go test ./internal/wal` cuts a valid log at every byte offset and flips every byte, and `go test ./internal/wal -fuzz FuzzRecover` fuzzes recovery.

### Safety checks

`sim.Safety` runs after every simulated step and checks the five properties of Raft's figure 3: election safety, leader append-only, log matching, leader completeness and state machine safety. `go test ./internal/sim` runs 60 seeds of five servers under 10% message loss, duplication, partitions, crashes and restarts while clients keep proposing, then requires every server to converge to the same log. The checker is itself tested on hand-built violating snapshots.

### Key-value store

`internal/kv` is the state machine on top of the log: `Get`, `Put`, `Delete` and `CAS` (compare-and-swap, optionally "only if absent"). Commands are encoded into log entries; every server applies the same entries in the same order and so reaches the same state. A client that hears nothing must retry, and a retry can land in the log twice, so each command carries `(client, seq)` and the machine keeps the last `seq` and reply per client: a repeat returns the stored reply and changes nothing. Reads go through the log too (see [docs/DECISIONS.md](docs/DECISIONS.md)). `go test ./internal/kv` covers the encoding, edge cases (empty value versus missing key, stale and malformed commands, no aliasing of caller bytes) and a simulated cluster where three clients retry every 10 ticks through crashes, partitions and 10% message loss: each client's replies must match a sequential model, all five servers must end in identical state, and the test fails unless duplicates really reached the log. There is no network server yet; that is the real-cluster item.

## Develop

```
go vet ./...
go test -race -count=1 ./...
```

Needs Go 1.22 or newer. CI runs the same commands plus a `gofmt` check. Design choices are recorded in [docs/DECISIONS.md](docs/DECISIONS.md).
