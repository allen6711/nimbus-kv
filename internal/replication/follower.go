package replication

import (
	"context"
	"sync"
)

// LocalApplier is what a follower uses to apply replicated entries to its
// own storage engine. The server wires this to its storage.Engine.
type LocalApplier interface {
	ApplyPut(key, value []byte) error
	ApplyDelete(key []byte) error
}

// Follower receives Append RPCs from the leader and applies them locally.
// It also tracks the highest sequence number applied so we can answer
// "how stale am I?" queries.
type Follower struct {
	mu       sync.Mutex
	applier  LocalApplier
	applied  uint64
	expected uint64 // next expected sequence number
}

func NewFollower(applier LocalApplier) *Follower {
	return &Follower{applier: applier, expected: 1}
}

// Append applies the entries in order. If we see a gap (entry.Seq > expected),
// we reject — the leader needs to back up and resend from `expected`. This is
// the simplest "no gap" replication invariant.
func (f *Follower) Append(_ context.Context, entries []LogEntry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range entries {
		if e.Seq < f.expected {
			continue // duplicate, skip
		}
		if e.Seq > f.expected {
			return ErrGap
		}
		switch e.Op {
		case 1:
			if err := f.applier.ApplyPut(e.Key, e.Value); err != nil {
				return err
			}
		case 2:
			if err := f.applier.ApplyDelete(e.Key); err != nil {
				return err
			}
		}
		f.applied = e.Seq
		f.expected++
	}
	return nil
}

// Applied returns the highest sequence number applied locally.
func (f *Follower) Applied() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.applied
}

// ErrGap means the follower received an entry out of order.
var ErrGap = stringError("replication: gap in log; rewind to catch up")

type stringError string

func (s stringError) Error() string { return string(s) }
