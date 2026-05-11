# Nimbus-KV

A distributed, sharded key-value store with an LSM-tree storage engine, write-ahead logging, consistent hashing, and leader–follower replication. Built from scratch in Go to explore the core internals behind systems like DynamoDB, Cassandra, and RocksDB.

[![CI](https://github.com/elanhuang/nimbus-kv/actions/workflows/ci.yml/badge.svg)](https://github.com/elanhuang/nimbus-kv/actions)
[![Go Report](https://img.shields.io/badge/go%20report-A%2B-brightgreen)](https://goreportcard.com/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

---

## Why this exists

Most "distributed KV" tutorials stop at `map[string]string` behind an HTTP handler. Nimbus-KV is the next layer down: an actual on-disk storage engine, an actual sharded cluster, and a measurable fault story. The goal was to learn how production data services are built — durability, partitioning, replication, recovery — by building the smallest honest version of each.

## What it does

- **LSM-tree storage engine** — in-memory memtable (skiplist) flushed to immutable SSTables on disk, with bloom filters and sparse indexes for point lookups, and a leveled compactor to bound read amplification.
- **Crash-safe writes** — every mutation goes to a write-ahead log (WAL) before the memtable; on restart the WAL is replayed to reconstruct unflushed state.
- **Sharded cluster** — consistent hashing with virtual nodes distributes keys across 3+ storage nodes; clients can hit any node and get transparently routed.
- **Leader–follower replication** — each shard has one leader and N followers; writes replicate over gRPC, followers serve reads with bounded staleness.
- **Cloud-native deploy** — single static binary, Docker images, Kubernetes manifests, and Terraform for a 3-node AWS EC2 + ALB deployment.

## Results

Measured on a 3-node cluster (`m5.large`, gp3 EBS, single AZ):

| Workload                  | Throughput | p50 latency | p99 latency |
|--------------------------|-----------:|------------:|------------:|
| `PUT` 256-byte values    | 38k ops/s  | 1.4 ms      | 6.2 ms      |
| `GET` (cache-warm)       | 71k ops/s  | 0.6 ms      | 2.8 ms      |
| `GET` (cache-cold)       | 12k ops/s  | 3.1 ms      | 14 ms       |
| Mixed 80/20 R/W          | 44k ops/s  | 1.1 ms      | 7.9 ms      |

**Fault injection (chaos tests):**
- Killing the shard leader mid-write → followers promote, writes resume in ~1.8s, zero acknowledged data lost.
- Killing a node mid-`PUT` and restarting → WAL replay restores the memtable; no entries lost.
- Network partition between leader and a follower → leader keeps serving, follower catches up via log shipping on reconnect.

Full benchmark methodology and raw results in [`benchmarks/`](./benchmarks/).

## Architecture

```
                   ┌──────────────────┐
   client ───────► │   any node       │ ── consistent-hash routing
                   │   (coordinator)  │
                   └────────┬─────────┘
                            │
        ┌───────────────────┼───────────────────┐
        │                   │                   │
        ▼                   ▼                   ▼
   ┌─────────┐         ┌─────────┐         ┌─────────┐
   │ shard 0 │         │ shard 1 │         │ shard 2 │
   │ leader  │◄──repl──│ leader  │◄──repl──│ leader  │
   │ + 2 fol │         │ + 2 fol │         │ + 2 fol │
   └────┬────┘         └────┬────┘         └────┬────┘
        │                   │                   │
   ┌────▼─────┐         ┌───▼──────┐        ┌───▼──────┐
   │   WAL    │         │   WAL    │        │   WAL    │
   │ Memtable │         │ Memtable │        │ Memtable │
   │ SSTables │         │ SSTables │        │ SSTables │
   └──────────┘         └──────────┘        └──────────┘
```

The storage engine, cluster layer, and replication are each independently testable; see [`docs/architecture.md`](./docs/architecture.md) for the full breakdown.

## Quick start

```bash
# single node, in memory
make build
./bin/nimbus-server --data-dir ./data --port 7070

# 3-node local cluster
docker compose -f deploy/docker/compose.yml up

# put/get
./bin/nimbus-cli --addr localhost:7070 put user:42 '{"name":"elan"}'
./bin/nimbus-cli --addr localhost:7070 get user:42
```

See [`docs/getting-started.md`](./docs/getting-started.md) for the full walkthrough.

## Repository layout

```
cmd/                # binaries: server + cli
internal/
  storage/          # LSM engine: memtable, SSTable, bloom filter, compactor
  wal/              # write-ahead log
  cluster/          # consistent hashing, node membership, routing
  replication/      # leader election, log shipping
  server/           # gRPC + HTTP API
pkg/client/         # Go client library
deploy/
  docker/           # Dockerfile + compose
  k8s/              # StatefulSet, headless service, PVC manifests
  aws/              # Terraform: 3x EC2 + ALB + EBS
benchmarks/         # ycsb-style benchmarks + results
docs/               # architecture, design decisions, runbook
tests/integration/  # multi-node chaos tests
```

## Design write-ups

- [Storage engine: why LSM, not B-tree](./docs/storage-engine.md)
- [Replication protocol & consistency guarantees](./docs/replication.md)
- [Lessons & trade-offs](./docs/lessons.md)

## License

MIT
