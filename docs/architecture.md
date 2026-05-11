# Architecture

Nimbus-KV is structured as three independently-testable layers:

```
              ┌──────────────────────────────────┐
              │  HTTP / gRPC API   (server/)     │
              └──────────────┬───────────────────┘
                             │
              ┌──────────────▼───────────────────┐
              │  Cluster + Replication           │
              │  ring.go, membership.go,         │
              │  leader.go, follower.go          │
              └──────────────┬───────────────────┘
                             │
              ┌──────────────▼───────────────────┐
              │  Storage Engine (LSM)            │
              │  WAL → Memtable → SSTables       │
              └──────────────────────────────────┘
```

## Write path

```
client PUT k=v
       │
       ▼
coordinator (any node) ──ring.Owner(k)──► owner node
                                                │
                                                ▼
                                          leader of shard
                                                │
                              ┌─────────────────┼─────────────────┐
                              │                 │                 │
                              ▼                 ▼                 ▼
                          WAL.Append        ┌─────────┐      ┌─────────┐
                          (fsync)           │follower1│      │follower2│
                              │             │ Append  │      │ Append  │
                              ▼             │  (fsync)│      │  (fsync)│
                          Memtable.Put      └────┬────┘      └────┬────┘
                              │                  │                │
                              └──────────────────┴────────────────┘
                                       wait for quorum (2/3)
                                              │
                                              ▼
                                        return success
```

The leader's local WAL fsync plus one follower ack = quorum of 2 out of 3. A power loss on the leader after `Replicate` returns is recoverable: the write is on disk locally AND on at least one follower.

## Read path

```
client GET k
   │
   ▼
coordinator ──ring.Owner(k)──► owner node
                                  │
                                  ▼
                       ┌──── memtable.Get ────┐
                       │  hit? → return       │
                       └──────────┬───────────┘
                                  │ miss
                                  ▼
                       ┌──── immutable mem ───┐
                       │  hit? → return       │
                       └──────────┬───────────┘
                                  │ miss
                                  ▼
                       ┌─── L0 SSTables ──────┐
                       │ newest → oldest      │
                       │ bloom filter → block │
                       └──────────┬───────────┘
                                  │ miss
                                  ▼
                       ┌─── L1+ SSTables ─────┐
                       │ binary-search level  │
                       │ → bloom → block      │
                       └──────────┬───────────┘
                                  ▼
                            not found / value
```

A tombstone at any layer terminates the search early.

## Compaction

- **L0** files have overlapping key ranges (they're just memtable snapshots flushed in time order). Read amplification grows linearly with L0 size, so we trigger compaction at 4 files.
- **L1+** files within a level have non-overlapping key ranges, allowing O(log n) binary search per level.
- v1 implements **L0 → L1 full merge**: all L0 files plus all overlapping L1 files are merged into one new L1 file. v2 should add leveled compaction (Size-Tiered or Leveled, à la RocksDB) to bound write amplification.

## Failure model

| Failure                                   | Behavior                                                       |
|-------------------------------------------|----------------------------------------------------------------|
| Node crashes mid-write (before fsync)     | Write lost — never acked to client. Correct.                   |
| Node crashes after fsync, before flush    | WAL replay on restart reconstructs memtable.                   |
| Node crashes after flush                  | SSTable already on disk; no recovery needed.                   |
| Leader crashes                            | Follower with highest applied seq promotes (manual in v1).     |
| Network partition (leader isolated)       | Leader can keep accepting writes briefly (no fencing in v1).   |
| Disk corruption (bad CRC in SSTable)      | Per-record CRC catches it; read fails loudly.                  |
| Torn WAL write (partial record on crash)  | Replay stops at the torn record; nothing after it is read.     |

See [`replication.md`](./replication.md) for the full consistency story.
