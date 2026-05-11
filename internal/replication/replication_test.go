package replication

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type stubReplica struct {
	id   string
	fail bool
	mu   sync.Mutex
	got  []LogEntry
}

func (s *stubReplica) ID() string { return s.id }
func (s *stubReplica) Append(_ context.Context, entries []LogEntry) error {
	if s.fail {
		return errors.New("network down")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.got = append(s.got, entries...)
	return nil
}

func TestLeader_QuorumOfThree_AllHealthy(t *testing.T) {
	a := &stubReplica{id: "a"}
	b := &stubReplica{id: "b"}
	l := NewLeader([]Replica{a, b}, 2) // quorum 2 = leader + 1 follower

	if err := l.Replicate(context.Background(), 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("replicate: %v", err)
	}
}

func TestLeader_QuorumOfThree_OneFollowerDown(t *testing.T) {
	a := &stubReplica{id: "a", fail: true}
	b := &stubReplica{id: "b"}
	l := NewLeader([]Replica{a, b}, 2)

	// Should still succeed: leader + healthy follower = quorum.
	if err := l.Replicate(context.Background(), 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("expected success with 1 follower down: %v", err)
	}
}

func TestLeader_QuorumLostWhenBothFollowersDown(t *testing.T) {
	a := &stubReplica{id: "a", fail: true}
	b := &stubReplica{id: "b", fail: true}
	l := NewLeader([]Replica{a, b}, 2)

	err := l.Replicate(context.Background(), 1, []byte("k"), []byte("v"))
	if !errors.Is(err, ErrQuorumLost) {
		t.Fatalf("expected ErrQuorumLost, got %v", err)
	}
}

func TestLeader_SequenceNumbersMonotonic(t *testing.T) {
	a := &stubReplica{id: "a"}
	l := NewLeader([]Replica{a}, 2)

	for i := 0; i < 10; i++ {
		if err := l.Replicate(context.Background(), 1, []byte("k"), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for i, e := range a.got {
		if e.Seq != uint64(i+1) {
			t.Fatalf("entry %d has seq %d, want %d", i, e.Seq, i+1)
		}
	}
}

type stubApplier struct {
	puts map[string][]byte
}

func (s *stubApplier) ApplyPut(k, v []byte) error {
	s.puts[string(k)] = v
	return nil
}
func (s *stubApplier) ApplyDelete(k []byte) error {
	delete(s.puts, string(k))
	return nil
}

func TestFollower_AppliesInOrder(t *testing.T) {
	app := &stubApplier{puts: map[string][]byte{}}
	f := NewFollower(app)

	entries := []LogEntry{
		{Seq: 1, Op: 1, Key: []byte("a"), Value: []byte("1")},
		{Seq: 2, Op: 1, Key: []byte("b"), Value: []byte("2")},
		{Seq: 3, Op: 2, Key: []byte("a")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := f.Append(ctx, entries); err != nil {
		t.Fatal(err)
	}
	if _, ok := app.puts["a"]; ok {
		t.Fatalf("expected 'a' deleted")
	}
	if string(app.puts["b"]) != "2" {
		t.Fatalf("expected b=2")
	}
	if f.Applied() != 3 {
		t.Fatalf("applied=%d want 3", f.Applied())
	}
}

func TestFollower_RejectsGap(t *testing.T) {
	app := &stubApplier{puts: map[string][]byte{}}
	f := NewFollower(app)

	// Skip seq 1, jump straight to seq 5.
	err := f.Append(context.Background(), []LogEntry{
		{Seq: 5, Op: 1, Key: []byte("a"), Value: []byte("v")},
	})
	if !errors.Is(err, ErrGap) {
		t.Fatalf("expected ErrGap, got %v", err)
	}
}
