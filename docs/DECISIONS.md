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
