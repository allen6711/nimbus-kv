//go:build integration

// Package integration spins up multiple in-process engines and exercises
// failure scenarios end-to-end. Real chaos tests against the docker-compose
// cluster live in tests/chaos/ and are run via `make test-chaos`.
package integration

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/elanhuang/nimbus-kv/internal/replication"
	"github.com/elanhuang/nimbus-kv/internal/storage"
)

// engineApplier adapts a storage.Engine to the replication.LocalApplier
// interface so a follower can apply log entries directly to local storage.
type engineApplier struct {
	e *storage.Engine
}

func (a *engineApplier) ApplyPut(k, v []byte) error { return a.e.Put(k, v) }
func (a *engineApplier) ApplyDelete(k []byte) error { return a.e.Delete(k) }

// followerReplica wraps a follower so it satisfies replication.Replica for
// the leader. In production this would be a gRPC client.
type followerReplica struct {
	id string
	f  *replication.Follower
}

func (r *followerReplica) ID() string { return r.id }
func (r *followerReplica) Append(ctx context.Context, entries []replication.LogEntry) error {
	return r.f.Append(ctx, entries)
}

func TestThreeNodeShard_WritesReplicateAndPersist(t *testing.T) {
	dir := t.TempDir()
	engines := make([]*storage.Engine, 3)
	for i := range engines {
		e, err := storage.NewEngine(filepath.Join(dir, fmt.Sprintf("n%d", i)))
		if err != nil {
			t.Fatal(err)
		}
		engines[i] = e
		defer e.Close()
	}

	// Build the replication topology: engine[0] is the leader, [1]+[2] are followers.
	followers := []replication.Replica{
		&followerReplica{id: "n1", f: replication.NewFollower(&engineApplier{engines[1]})},
		&followerReplica{id: "n2", f: replication.NewFollower(&engineApplier{engines[2]})},
	}
	leader := replication.NewLeader(followers, 2)

	// Drive 100 writes through the leader, replicating to all followers.
	for i := 0; i < 100; i++ {
		key := []byte(fmt.Sprintf("key-%d", i))
		val := []byte(fmt.Sprintf("val-%d", i))
		if err := engines[0].Put(key, val); err != nil {
			t.Fatal(err)
		}
		if err := leader.Replicate(context.Background(), 1, key, val); err != nil {
			t.Fatalf("replicate %d: %v", i, err)
		}
	}

	// Every node should have every key.
	for nodeIdx, e := range engines {
		for i := 0; i < 100; i++ {
			key := []byte(fmt.Sprintf("key-%d", i))
			want := []byte(fmt.Sprintf("val-%d", i))
			got, ok, err := e.Get(key)
			if err != nil || !ok {
				t.Fatalf("node %d missing %s (ok=%v err=%v)", nodeIdx, key, ok, err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("node %d: key %s got %q want %q", nodeIdx, key, got, want)
			}
		}
	}
}

func TestQuorum_TolerateOneFollowerFailure(t *testing.T) {
	dir := t.TempDir()
	leaderEng, _ := storage.NewEngine(filepath.Join(dir, "leader"))
	followerEng, _ := storage.NewEngine(filepath.Join(dir, "follower"))
	defer leaderEng.Close()
	defer followerEng.Close()

	healthy := &followerReplica{
		id: "healthy",
		f:  replication.NewFollower(&engineApplier{followerEng}),
	}
	// Dead follower returns no errors but never sees the writes — modeled as
	// a slow/partitioned node that the leader times out on.
	dead := &deadReplica{}

	leader := replication.NewLeader([]replication.Replica{healthy, dead}, 2)
	leaderEng.Put([]byte("k"), []byte("v"))
	if err := leader.Replicate(context.Background(), 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("expected success despite dead follower, got %v", err)
	}

	if got, ok, _ := followerEng.Get([]byte("k")); !ok || !bytes.Equal(got, []byte("v")) {
		t.Fatalf("healthy follower missed write")
	}
}

type deadReplica struct{}

func (d *deadReplica) ID() string { return "dead" }
func (d *deadReplica) Append(_ context.Context, _ []replication.LogEntry) error {
	return fmt.Errorf("unreachable")
}
