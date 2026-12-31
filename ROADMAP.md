# Roadmap

Work goes in order. Each item ships with tests and documentation. Version 1 is complete; Version 2 is the current work.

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

## Version 2

Target: January 5. Version 1 is one Raft group with everything in memory. Version 2 grows it into a sharded database with transactions. Every item is checked in the simulator, with planted bugs that the checks must catch.

- [ ] **Fast reads.** (ReadIndex done and merged; leases and drifting clocks still to do.) Linearizable reads that skip the log, first by confirming leadership (ReadIndex), then with leases. The simulator gains drifting clocks, and must catch a lease that trusts them too much.
- [ ] **Batching and pipelining.** Group many commands into one disk sync and send without waiting for each reply. Throughput and latency before and after.
- [ ] **Online membership.** Add and remove servers of a running cluster from the command line. New servers catch up as non-voting learners first.
- [ ] **Chunked snapshots.** Send large snapshots in pieces and resume after a lost connection or a change of leader.
- [ ] **Storage engine.** A log-structured merge tree with sorted files, Bloom filters and compaction, so data can outgrow memory. Tested by crashing at every write.
- [ ] **Sharding.** Many Raft groups in each server, a replicated shard map, and clients that find the right group.
- [ ] **Moving shards.** Move a shard between groups while clients keep writing, without losing or repeating a command.
- [ ] **Transactions across shards.** Two-phase commit in which every participant is a Raft group, so a crashed coordinator cannot block forever. Histories are checked for strict serializability.

## Later

- [ ] Encryption and authentication between servers and clients
