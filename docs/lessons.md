# Lessons and trade-offs

A running log of what I'd do differently and why.

## What worked

**Separating the storage engine from the cluster.** The engine knows nothing about replicas; the replication layer knows nothing about SSTables. This meant I could write deep unit tests for each — bloom filter false-positive rate, WAL torn-write recovery, ring rebalance on node removal — without spinning up multi-node integration tests every time. The integration tests then only need to cover *interactions*.

**WAL fsync as the durability boundary.** Early on I tried to be clever and only fsync every N writes for throughput. This made the recovery semantics impossible to reason about: "your write is durable if N more writes follow it" is a useless guarantee. Going back to fsync-per-write cost ~3× throughput but gave a contract I could explain in one sentence, which paid back the throughput in interview conversations and in test correctness.

**Tombstones as in-band records.** My first version handled deletes by removing keys from the memtable. That broke as soon as the key existed in a lower SSTable — the delete didn't shadow it. Making deletes write a tombstone record fixed it and unified the code paths: every operation is "append a record."

## What I'd change in v2

**Leveled or size-tiered compaction.** The L0→L1 full-merge compactor is correct but has high write amplification: rewriting all of L1 every time L0 fills. RocksDB-style leveled compaction (bound the size ratio between levels, compact one file at a time) would cut write amplification from O(n) to O(log n).

**Group commit on the WAL.** Every `Put` does its own fsync — fine for correctness, expensive on throughput. Batching writes that arrive within a ~1ms window into a single fsync would likely 5–10× throughput on a busy node, at the cost of <1ms p99 latency.

**Real consensus (Raft).** The current "deterministic leader by lowest node ID" is enough to demonstrate the trade-off but has a split-brain window during partition + recovery. Replacing the replication layer with `etcd/raft` would close that, give us log terms / fencing, and make snapshot transfer for new replicas straightforward.

**Block compression.** Snappy on data blocks would cut disk footprint ~3× on typical JSON values. The hooks are there (each block is length-prefixed), I just didn't wire a compressor.

**A proper benchmark harness.** The numbers in [`benchmarks/`](../benchmarks/) are from a single-run YCSB-style loop. A serious harness would run multiple trials, report p50/p90/p99/p99.9, vary value sizes, and graph the latency CDF.

## What I got wrong

**The first SSTable format had no length prefix on the bloom or index blocks**, so on read I couldn't tell where one ended and the next began. The footer's offsets fix this; the rewrite took an afternoon and now the format is extensible (new block types just need new footer fields).

**The memtable Get returned `(value, found)`** for the first week, which silently broke deletes — a tombstone returned `not found`, so the caller fell through to the SSTable layer and got the OLD value. The fix was returning `(value, found, isTombstone)` and making every caller honor the tombstone flag. The lesson: when a return type can't distinguish two semantically different outcomes, the bug is structural; widen the type.

**I optimized the bloom filter before profiling.** I'd built a 4-hash bloom filter from scratch when the FNV-1a-based double-hashing pattern in `bloom.go` is both simpler and faster for our key sizes. Profile first, optimize the hot path that's actually hot.

## What I learned that I didn't expect

The hardest bug in the project wasn't in any single file. It was in the **memtable handoff during flush**: the active memtable, the immutable memtable being flushed, and the new SSTable all exist at the same time during a window of milliseconds, and a `Get` arriving in that window had to consider all three in the right order. I had to draw the timeline on paper before the read-path code in `engine.go` made sense. Distributed systems papers talk about "consistency models" — I'd read about them. Living in the window where you can break one was the lesson.
