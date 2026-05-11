# Storage engine: why LSM, not B-tree

The two dominant on-disk index structures are B-trees (Postgres, MySQL InnoDB) and LSM-trees (RocksDB, Cassandra, DynamoDB). Nimbus uses an LSM. Here's why.

## The workload assumption

Nimbus targets the same shape of workload as DynamoDB or Cassandra: lots of point writes and point reads, value sizes from tens of bytes to a few KB, where write throughput matters as much as read latency. Range scans matter but are not the hot path.

## What B-trees give you

B-trees keep data sorted in-place on disk in fixed-size pages. Every write is a random page read, modify, write — typically multiple pages because of splits — and every read is O(log n) page reads.

The good: range scans are trivial (just walk leaves), reads are predictable, no compaction.

The bad: writes are random I/O. On rotational disks this is catastrophic; on SSDs it's merely expensive, and it amplifies wear. Concurrency requires careful locking (or copy-on-write trickery).

## What LSM-trees give you

Writes go to an in-memory buffer (the memtable). When it fills, it's flushed sequentially to a new immutable file on disk (an SSTable). Reads check the memtable, then each SSTable in newest-to-oldest order.

The good: every disk write is sequential, which is ~10–100× faster than random on rotating media and ~2–5× faster on SSDs (and easier on the flash translation layer). Writes also batch naturally — a 4 MiB memtable flush is one sequential write regardless of how many keys it contains.

The bad: reads can touch multiple files (read amplification), so we need bloom filters and a compactor.

## How Nimbus's LSM is laid out

```
                   ┌─────────────┐
        writes ───►│  Memtable   │ ◄── reads check here first
                   │ (skiplist)  │
                   └──────┬──────┘
                          │ flush at 4 MiB
                          ▼
            ┌────────────────────────────────┐
       L0 → │ sst-L0-001  sst-L0-002  ...    │ ◄── overlapping ranges
            └──────────────┬─────────────────┘
                           │ merge at 4 files
                           ▼
            ┌────────────────────────────────┐
       L1 → │ sst-L1-001 → sst-L1-002 → ...  │ ◄── disjoint ranges
            └────────────────────────────────┘
```

## Read amplification is bounded by:

1. **Bloom filters** in every SSTable. Lookups against the filter are O(k) memory accesses (k = ~7 for a 1% false positive rate). A negative result means we skip the disk entirely.
2. **Sparse index blocks** at the tail of every SSTable. The index has one entry per ~64 KB data block, so a typical 16 MiB SSTable has ~256 index entries — we binary-search the index in memory, then read exactly one block from disk.
3. **Compaction** keeps L0 small (≤4 files) and merges into L1, where files are disjoint and we use a single binary search to pick the right one.

## Write amplification

The honest answer: this v1 has higher write amplification than it needs to. Every L0 → L1 compaction rewrites all overlapping L1 data. A production engine uses size-tiered or leveled compaction to bound the amplification factor to ~10×. Documented in [lessons.md](./lessons.md) as the most important v2 work.

## What I chose not to do

- **Compression.** Snappy or zstd on each data block would cut disk footprint by ~3× for typical JSON. Skipped because the goal was to understand the engine, not the compression library.
- **MVCC / snapshots.** A real engine keeps multiple versions per key and uses a sequence-number-watermark to decide when tombstones can be dropped. Nimbus drops tombstones at the bottommost level, which is correct because there are no readers above the engine.
- **B-tree style mmap.** mmap is tempting but introduces hard-to-reason-about failure modes around SIGBUS on disk errors. Pread-based I/O is more code but more predictable.

## What I learned

The hardest part wasn't any single component — the memtable, the SSTable, the bloom filter are all small. It was reasoning about **the interactions during a flush**: the memtable handoff window where a new memtable is taking writes, the old one is still serving reads, the WAL is being rotated, and an SSTable is being built — and making sure a `Get` during that window always returns the right answer. The "Read path" section in [architecture.md](./architecture.md) is the result of getting that wrong twice.
