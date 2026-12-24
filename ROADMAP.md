# Roadmap

Work goes in order. Each item ships with tests and documentation. The project is finished when everything under "Version 1" is checked.

## Version 1

- [x] **Foundation.** Go module, CI with the race detector, and a consensus core that takes events in and returns actions, with no I/O.
- [x] **Simulator.** Virtual clock, network and disks driven by one seed, with exact replay.
- [x] **Elections.** Leader election with pre-vote. At most one leader per term, checked under partitions.
- [x] **Replication.** Log replication and commitment, with Raft's safety properties checked after every simulated step.
- [x] **Durability.** Checksummed write-ahead log that recovers from torn writes and crashes at any point.
- [x] **Key-value store.** Get, put, delete and compare-and-swap, with client sessions so that retries apply once.
- [x] **Linearizability checker.** Check client histories from thousands of random simulations, and prove that planted bugs are caught.
- [x] **Snapshots.** Log compaction, and sending a snapshot to a follower that is too far behind for the log.
- [x] **Membership.** Adding or removing servers safely, one at a time, with the configuration carried by the log and by snapshots.
- [x] **Real cluster.** Network transport, a command-line client, and a local cluster whose servers can be killed while it runs.
- [x] **Replay viewer.** A browser timeline of any simulated run.
- [x] **Benchmarks.** Throughput, latency and failover time, with hardware and settings recorded.

## Later

- [ ] Sharding across several Raft groups
- [ ] Transactions across keys
