# quorumkv

A distributed key-value database in Go that stays correct while its servers crash, stall and lose contact with each other. It implements the Raft consensus algorithm from scratch, and a simulator that tries to break it.

**Status:** early. The consensus core elects leaders (randomized timeouts, pre-vote, heartbeats); a deterministic simulator (`internal/sim`) can already replay faulty runs exactly; leader election with pre-vote and log replication (with Raft's safety properties checked after every simulated step) work under simulated faults; durability of the log (a write-ahead log with torn-write recovery) is next. [ROADMAP.md](ROADMAP.md) tracks progress.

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

`internal/sim` runs a cluster on a virtual clock. One seed decides message delay, loss, duplication and the fault schedule; crashes keep a server's simulated disk (term, vote and log) and lose its in-flight messages; partitions drop messages between groups. Every event is traced, and `World.Digest()` hashes the trace: equal digests mean identical runs. The simulated disk is an in-memory copy that is always written whole and in order; torn writes and the write-ahead log arrive with the Durability item.

### Safety checks

`sim.Safety` runs after every simulated step and checks the five properties of Raft's figure 3: election safety, leader append-only, log matching, leader completeness and state machine safety. `go test ./internal/sim` runs 60 seeds of five servers under 10% message loss, duplication, partitions, crashes and restarts while clients keep proposing, then requires every server to converge to the same log. The checker is itself tested on hand-built violating snapshots.

## Develop

```
go vet ./...
go test -race -count=1 ./...
```

Needs Go 1.22 or newer. CI runs the same commands plus a `gofmt` check. Design choices are recorded in [docs/DECISIONS.md](docs/DECISIONS.md).
