package cluster

import (
	"fmt"
	"testing"
)

func TestRing_OwnerStable(t *testing.T) {
	r := NewRing()
	r.AddNode("node-a")
	r.AddNode("node-b")
	r.AddNode("node-c")

	first := r.Owner([]byte("user:42"))
	for i := 0; i < 100; i++ {
		if got := r.Owner([]byte("user:42")); got != first {
			t.Fatalf("owner not stable: got %q want %q", got, first)
		}
	}
}

func TestRing_LoadIsRoughlyBalanced(t *testing.T) {
	r := NewRing()
	nodes := []string{"a", "b", "c", "d", "e"}
	for _, n := range nodes {
		r.AddNode(n)
	}

	const samples = 10000
	counts := map[string]int{}
	for i := 0; i < samples; i++ {
		owner := r.Owner([]byte(fmt.Sprintf("key-%d", i)))
		counts[owner]++
	}

	// With 5 nodes and 64 virtual nodes each, no single node should hold
	// more than ~35% of keys.
	expected := samples / len(nodes)
	for n, c := range counts {
		dev := float64(c-expected) / float64(expected)
		if dev > 0.5 || dev < -0.5 {
			t.Errorf("node %s holds %d (expected ~%d, deviation %.1f%%)", n, c, expected, dev*100)
		}
	}
}

func TestRing_RemovalShiftsMinimalKeys(t *testing.T) {
	r := NewRing()
	for _, n := range []string{"a", "b", "c", "d", "e"} {
		r.AddNode(n)
	}

	const samples = 10000
	before := make(map[string]string, samples)
	for i := 0; i < samples; i++ {
		k := fmt.Sprintf("key-%d", i)
		before[k] = r.Owner([]byte(k))
	}

	r.RemoveNode("c")

	moved := 0
	for k, prev := range before {
		now := r.Owner([]byte(k))
		if now != prev {
			moved++
		}
	}
	// Only keys that previously belonged to "c" should move. With even load,
	// that's ~20% of keys. We allow up to 30% for variance.
	rate := float64(moved) / float64(samples)
	if rate > 0.30 {
		t.Fatalf("too many keys moved on removal: %.1f%%", rate*100)
	}
}

func TestRing_ReplicasAreDistinct(t *testing.T) {
	r := NewRing()
	for _, n := range []string{"a", "b", "c", "d"} {
		r.AddNode(n)
	}
	got := r.Replicas([]byte("anything"), 3)
	seen := map[string]bool{}
	for _, n := range got {
		if seen[n] {
			t.Fatalf("duplicate replica %s in %v", n, got)
		}
		seen[n] = true
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 replicas, got %d: %v", len(got), got)
	}
}
