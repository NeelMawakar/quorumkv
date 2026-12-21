# Roadmap

Work goes in order. Each item ships with tests and documentation. The project is finished when everything under "Version 1" is checked.

## Version 1

- [x] **Foundation.** Go module, CI with the race detector, and a consensus core that takes events in and returns actions, with no I/O.
- [x] **Simulator.** Virtual clock, network and disks driven by one seed, with exact replay.
- [ ] **Elections.** Leader election with pre-vote. At most one leader per term, checked under partitions.
- [ ] **Replication.** Log replication and commitment, with Raft's safety properties checked after every simulated step.
- [ ] **Durability.** Checksummed write-ahead log that recovers from torn writes and crashes at any point.
- [ ] **Key-value store.** Get, put, delete and compare-and-swap, with client sessions so that retries apply once.
- [ ] **Linearizability checker.** Check client histories from thousands of random simulations, and prove that planted bugs are caught.
- [ ] **Snapshots and membership.** Log compaction, and adding or removing servers safely.
- [ ] **Real cluster.** Network transport, a command-line client, and a local cluster whose servers can be killed while it runs.
- [ ] **Replay viewer.** A browser timeline of any simulated run.
- [ ] **Benchmarks.** Throughput, latency and failover time, with hardware and settings recorded.

## Later

- [ ] Sharding across several Raft groups
- [ ] Transactions across keys
