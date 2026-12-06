# quorumkv

A distributed key-value database in Go that stays correct while its servers crash, stall and lose contact with each other. It implements the Raft consensus algorithm from scratch, and a simulator that tries to break it.

**Status:** designed, not built yet. [ROADMAP.md](ROADMAP.md) tracks progress.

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
