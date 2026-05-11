// Package replication implements leader-follower log shipping for each
// shard. Writes go to the shard leader, which appends to its WAL, replicates
// to followers, and acknowledges when a quorum has persisted.
//
// This is an intentionally simpler model than Raft:
//
//   - Leaders are picked deterministically (lowest node ID among the
//     replica set) on cluster events; no leader election rounds.
//   - There is no log term / fencing token, so a stale leader could
//     accept writes briefly after a partition. Documented in
//     docs/replication.md as a known v1 limitation.
//
// What it DOES give us: durable, fault-tolerant writes with quorum
// acknowledgement, plus follower read scaling.
package replication

import (
	"context"
	"errors"
	"sync"
	"time"
)

// LogEntry is one replicated mutation.
type LogEntry struct {
	Seq   uint64
	Op    uint8 // 1=put, 2=delete; mirrors storage.WALOp
	Key   []byte
	Value []byte
}

// Replica is the abstract follower endpoint. The real implementation is a
// gRPC client; tests use an in-memory stub.
type Replica interface {
	ID() string
	Append(ctx context.Context, entries []LogEntry) error
}

// Leader replicates writes to a set of followers and waits for a quorum.
type Leader struct {
	mu        sync.Mutex
	replicas  []Replica
	quorum    int
	nextSeq   uint64
	ackedSeq  uint64
	replTimeout time.Duration
}

// NewLeader creates a leader that requires `quorum` replicas (including
// itself) to ack a write before returning success. For a 3-node shard
// (1 leader + 2 followers), a quorum of 2 means we tolerate one follower
// down without blocking writes.
func NewLeader(replicas []Replica, quorum int) *Leader {
	return &Leader{
		replicas:    replicas,
		quorum:      quorum,
		replTimeout: 2 * time.Second,
	}
}

// Replicate fans out one entry to all followers and waits until `quorum-1`
// followers have acked (the leader counts as one ack since it persisted
// before calling this).
//
// Returns ErrQuorumLost if not enough followers acked within the timeout.
func (l *Leader) Replicate(ctx context.Context, op uint8, key, value []byte) error {
	l.mu.Lock()
	l.nextSeq++
	entry := LogEntry{Seq: l.nextSeq, Op: op, Key: key, Value: value}
	replicas := append([]Replica(nil), l.replicas...)
	needed := l.quorum - 1 // leader already persisted
	l.mu.Unlock()

	if needed <= 0 {
		return nil // quorum of 1: leader alone is enough
	}

	ctx, cancel := context.WithTimeout(ctx, l.replTimeout)
	defer cancel()

	resultCh := make(chan error, len(replicas))
	for _, r := range replicas {
		r := r
		go func() {
			resultCh <- r.Append(ctx, []LogEntry{entry})
		}()
	}
	acks := 0
	failures := 0
	for i := 0; i < len(replicas); i++ {
		err := <-resultCh
		if err == nil {
			acks++
			if acks >= needed {
				l.mu.Lock()
				if entry.Seq > l.ackedSeq {
					l.ackedSeq = entry.Seq
				}
				l.mu.Unlock()
				return nil
			}
		} else {
			failures++
			if len(replicas)-failures < needed {
				return ErrQuorumLost
			}
		}
	}
	return ErrQuorumLost
}

// AckedSeq returns the highest committed sequence number — useful for
// follower-staleness metrics and read consistency checks.
func (l *Leader) AckedSeq() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ackedSeq
}

// ErrQuorumLost indicates the leader could not get enough follower acks.
var ErrQuorumLost = errors.New("replication: quorum lost")
