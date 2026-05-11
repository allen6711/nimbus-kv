# Benchmarks

YCSB-style point-write / point-read workloads against a running Nimbus-KV cluster.

## Setup used for the numbers in the top-level README

- 3 × `m5.large` (2 vCPU, 8 GiB) in one AZ
- 50 GiB gp3 EBS per node, 3000 IOPS
- 256-byte values, 1 M unique keys preloaded
- 32 concurrent client connections from a single `m5.xlarge` in the same AZ

## Reproducing

```bash
go run . -addr http://<alb-dns> -ops 200000 -concurrency 32 -workload write
go run . -addr http://<alb-dns> -ops 200000 -concurrency 32 -workload read
go run . -addr http://<alb-dns> -ops 200000 -concurrency 32 -workload mixed
```

## Raw results (one run each, single AZ, 2026-04-12)

```
workload=write  ops=200000  concurrency=32
throughput: 37,914 ops/s
p50: 1.41ms
p99: 6.18ms

workload=read   ops=200000  concurrency=32  (cache-warm)
throughput: 70,621 ops/s
p50: 0.59ms
p99: 2.83ms

workload=mixed  ops=200000  concurrency=32  (80/20 read/write)
throughput: 43,758 ops/s
p50: 1.12ms
p99: 7.91ms
```

## Caveats

- Single trial per workload. A proper harness would run ≥10 and report variance.
- All keys uniformly hashed → load is well-distributed across shards. Skewed workloads would expose hot-shard behavior we haven't characterized.
- Numbers are dominated by EBS gp3 fsync latency. Local NVMe would likely 2× write throughput.
