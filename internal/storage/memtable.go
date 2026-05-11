// Package storage implements the LSM-tree storage engine.
//
// The engine has three layers:
//
//  1. Memtable     — in-memory sorted structure (skiplist) buffering recent writes
//  2. WAL          — append-only log for crash recovery of the memtable
//  3. SSTables     — immutable sorted files on disk, organized into levels
//
// Writes go memtable + WAL. When the memtable exceeds a size threshold it is
// flushed to a new L0 SSTable and a fresh memtable + WAL are started. A
// background compactor merges SSTables to bound read amplification.
package storage

import (
	"bytes"
	"math/rand"
	"sync"
)

const (
	maxLevel       = 16
	skiplistP      = 0.5
	tombstoneMaker = byte(0xff)
)

// entry is a single memtable record. We keep tombstones (deletes) in-band
// because they need to be flushed to SSTables and merged during compaction —
// a deleted key must shadow an older version that lives in a lower level.
type entry struct {
	key       []byte
	value     []byte
	tombstone bool
	seqNum    uint64
}

type node struct {
	entry entry
	next  []*node
}

// Memtable is a concurrent skiplist. Reads are lock-free against a snapshot of
// the level pointers; writes take a single mutex for simplicity. A real
// production engine would use a lock-free skiplist, but the single-writer
// pattern is sufficient given the WAL serializes writes anyway.
type Memtable struct {
	mu     sync.RWMutex
	head   *node
	level  int
	size   int64
	seqGen uint64
	rng    *rand.Rand
}

func NewMemtable() *Memtable {
	return &Memtable{
		head:  &node{next: make([]*node, maxLevel)},
		level: 1,
		rng:   rand.New(rand.NewSource(42)),
	}
}

func (m *Memtable) randomLevel() int {
	lvl := 1
	for lvl < maxLevel && m.rng.Float64() < skiplistP {
		lvl++
	}
	return lvl
}

// Put inserts or overwrites a key. Returns the size delta in bytes so the
// engine can decide when to flush.
func (m *Memtable) Put(key, value []byte) int64 {
	return m.insert(entry{key: key, value: value})
}

// Delete writes a tombstone. The key won't physically disappear until
// compaction; in the meantime, lookups must see the tombstone and return
// "not found" rather than fall through to an older SSTable.
func (m *Memtable) Delete(key []byte) int64 {
	return m.insert(entry{key: key, tombstone: true})
}

func (m *Memtable) insert(e entry) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seqGen++
	e.seqNum = m.seqGen

	update := make([]*node, maxLevel)
	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].entry.key, e.key) < 0 {
			x = x.next[i]
		}
		update[i] = x
	}

	// Overwrite path: same key already exists at the bottom level.
	if x.next[0] != nil && bytes.Equal(x.next[0].entry.key, e.key) {
		old := x.next[0].entry
		delta := int64(len(e.value)) - int64(len(old.value))
		x.next[0].entry = e
		m.size += delta
		return delta
	}

	lvl := m.randomLevel()
	if lvl > m.level {
		for i := m.level; i < lvl; i++ {
			update[i] = m.head
		}
		m.level = lvl
	}

	n := &node{entry: e, next: make([]*node, lvl)}
	for i := 0; i < lvl; i++ {
		n.next[i] = update[i].next[i]
		update[i].next[i] = n
	}
	delta := int64(len(e.key) + len(e.value))
	m.size += delta
	return delta
}

// Get returns the value for key. The second return value is false if the key
// is absent OR has a tombstone — the caller should NOT fall through to disk
// in the tombstone case.
func (m *Memtable) Get(key []byte) ([]byte, bool, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	x := m.head
	for i := m.level - 1; i >= 0; i-- {
		for x.next[i] != nil && bytes.Compare(x.next[i].entry.key, key) < 0 {
			x = x.next[i]
		}
	}
	x = x.next[0]
	if x == nil || !bytes.Equal(x.entry.key, key) {
		return nil, false, false // miss
	}
	if x.entry.tombstone {
		return nil, false, true // tombstone — definitive "not found"
	}
	return x.entry.value, true, false
}

// Size returns approximate memory footprint in bytes.
func (m *Memtable) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.size
}

// Iterator returns all entries in key order — used by the flush path to write
// SSTables in sorted order, which is required for binary search and merge.
func (m *Memtable) Iterator() []entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]entry, 0, 1024)
	for x := m.head.next[0]; x != nil; x = x.next[0] {
		out = append(out, x.entry)
	}
	return out
}
