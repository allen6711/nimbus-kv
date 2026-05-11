package storage

import (
	"bytes"
	"fmt"
	"testing"
)

func TestMemtable_PutGetDelete(t *testing.T) {
	m := NewMemtable()
	m.Put([]byte("hello"), []byte("world"))
	if v, ok, tomb := m.Get([]byte("hello")); !ok || tomb || !bytes.Equal(v, []byte("world")) {
		t.Fatalf("expected world, got v=%q ok=%v tomb=%v", v, ok, tomb)
	}
	m.Delete([]byte("hello"))
	if _, ok, tomb := m.Get([]byte("hello")); ok || !tomb {
		t.Fatalf("expected tombstone, got ok=%v tomb=%v", ok, tomb)
	}
}

func TestMemtable_OverwriteUpdatesSize(t *testing.T) {
	m := NewMemtable()
	m.Put([]byte("k"), []byte("aa"))
	s1 := m.Size()
	m.Put([]byte("k"), []byte("aaaa"))
	s2 := m.Size()
	if s2 <= s1 {
		t.Fatalf("expected size to grow on overwrite, got %d → %d", s1, s2)
	}
}

func TestMemtable_IteratorSorted(t *testing.T) {
	m := NewMemtable()
	keys := []string{"c", "a", "d", "b"}
	for _, k := range keys {
		m.Put([]byte(k), []byte("v"))
	}
	it := m.Iterator()
	want := []string{"a", "b", "c", "d"}
	for i, e := range it {
		if string(e.key) != want[i] {
			t.Fatalf("position %d: got %q want %q", i, e.key, want[i])
		}
	}
}

func TestBloomFilter_NoFalseNegatives(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)
	for i := 0; i < 1000; i++ {
		bf.Add([]byte(fmt.Sprintf("key-%d", i)))
	}
	// Every inserted key MUST be reported present.
	for i := 0; i < 1000; i++ {
		if !bf.Contains([]byte(fmt.Sprintf("key-%d", i))) {
			t.Fatalf("false negative on key-%d", i)
		}
	}
}

func TestBloomFilter_FalsePositiveRateBounded(t *testing.T) {
	bf := NewBloomFilter(1000, 0.01)
	for i := 0; i < 1000; i++ {
		bf.Add([]byte(fmt.Sprintf("in-%d", i)))
	}
	fp := 0
	for i := 0; i < 10000; i++ {
		if bf.Contains([]byte(fmt.Sprintf("out-%d", i))) {
			fp++
		}
	}
	// Designed for 1%, allow 3% before flagging.
	if rate := float64(fp) / 10000; rate > 0.03 {
		t.Fatalf("false positive rate too high: %.3f", rate)
	}
}

func BenchmarkMemtable_Put(b *testing.B) {
	m := NewMemtable()
	v := bytes.Repeat([]byte("x"), 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Put([]byte(fmt.Sprintf("key-%d", i)), v)
	}
}

func BenchmarkMemtable_Get(b *testing.B) {
	m := NewMemtable()
	v := bytes.Repeat([]byte("x"), 256)
	for i := 0; i < 10000; i++ {
		m.Put([]byte(fmt.Sprintf("key-%d", i)), v)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Get([]byte(fmt.Sprintf("key-%d", i%10000)))
	}
}
