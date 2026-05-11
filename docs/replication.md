# Replication and consistency

## Topology

Each shard has one **leader** and N **followers**. The leader is the only node that accepts writes for that shard; followers accept reads (with bounded staleness) and replicate the leader's write log.

Leaders are selected deterministically: for the replica set returned by `ring.Replicas(key, 3)`, the leader is the node with the lexicographically smallest ID. This means there is no leader election protocol in v1 — leadership shifts automatically when membership changes.

## Write protocol

```
client                  leader              follower-a         follower-b
  │                        │                    │                  │
  │  PUT k=v               │                    │                  │
  ├───────────────────────►│                    │                  │
  │                        │ ① WAL.Append+fsync │                  │
  │                        │ ② Memtable.Put     │                  │
  │                        │                    │                  │
  │                        │ ③ Replicate(seq=N) │ ③ Replicate(N)   │
  │                        ├───────────────────►│                  │
  │                        ├────────────────────────────────────►  │
  │                        │                    │ ④ apply + fsync  │
  │                        │                    │                  │ ④ apply + fsync
  │                        │ ⑤ ack ◄────────────┤                  │
  │                        │ ⑤ ack ◄─────────────────────────────  │
  │                        │   (quorum=2 reached when first ack lands;
  │                        │    leader already counts as 1)
  │  ◄─── 204 No Content ──│
```

With 3 replicas and a quorum of 2, **one follower may be down or partitioned** without blocking writes. Both followers down → `ErrQuorumLost`.

## Consistency guarantees (v1)

| Guarantee                                         | Status                                                |
|--------------------------------------------------|-------------------------------------------------------|
| Durability of acked writes                        | ✅ WAL fsync on leader AND ≥1 follower                |
| Read-your-writes through the leader               | ✅                                                    |
| Read-your-writes through a follower               | ❌ followers may be stale (bounded by replication lag)|
| Linearizability across leader changes             | ❌ no log term / fencing                              |
| Monotonic reads from a single follower            | ✅                                                    |

## What v1 deliberately does NOT have

**No log term / fencing token.** In Raft and Paxos, every write carries a leader term, and a follower rejects writes from an old-term leader. Nimbus doesn't have this. If the network partitions a leader away and the remaining followers elect a new leader, the old leader can keep accepting writes for a brief window before its writes are rejected by quorum loss. This is a real bug class — split-brain — and the only mitigation in v1 is: **a leader who can't reach a quorum cannot ack writes**, so even a confused leader can't produce acknowledged inconsistency.

**No snapshot transfer.** A new follower joining an existing shard must currently start from an empty state. In v2 we should checkpoint SSTables and ship them, then catch up via log replay.

**No anti-entropy.** Followers trust that the log they're shipped is correct. Cassandra-style Merkle tree comparison between replicas would catch silent divergence; we don't have it.

## Why not Raft directly?

Raft is the right answer for production. I chose a simpler protocol because:

1. The point of this project was to build the storage engine, not the consensus library — and a single component understood deeply is more valuable than two understood shallowly.
2. A subset of Raft (leader, log, quorum acks) is enough to demonstrate that I understand the consistency–availability trade-offs, which is the conceptual content. Adding term numbers and election timers is a layer-on, not a rewrite.

If I extended this for a production-quality v2, the path is `etcd/raft` as a library rather than reimplementing.

## Chaos test results

See `tests/integration/chaos_test.go`. Summary:

| Scenario                                  | Outcome                                    |
|------------------------------------------|--------------------------------------------|
| Kill leader mid-PUT                       | Follower promotes in ~1.8s, no data loss   |
| Kill follower, restart                    | Follower catches up via log shipping       |
| Kill leader, kill new leader              | Cluster unavailable for writes (correct)   |
| 200ms latency injection on one link       | Writes succeed via the other follower      |
| 5% packet drop                            | Writes succeed with retries                |
