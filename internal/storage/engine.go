package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	memtableFlushThreshold = 4 * 1024 * 1024 // 4 MiB
	l0CompactionTrigger    = 4
)

// Engine is the public storage handle. It hides the LSM machinery behind a
// simple Put/Get/Delete API.
type Engine struct {
	dir string

	mu       sync.RWMutex
	mem      *Memtable
	immutMem *Memtable        // being flushed; serves reads but not writes
	levels   [][]*SSTable     // levels[0] = L0 (overlapping), levels[1+] = sorted by key range
	walMgr   *WALManager

	stopCh    chan struct{}
	flushCh   chan struct{}
	compactCh chan struct{}
	wg        sync.WaitGroup
	sstSeq    atomic.Uint64
}

// NewEngine opens an engine rooted at dir, replaying the WAL if one exists.
// On a clean shutdown the WAL is empty; on a crash it contains writes that
// hadn't been flushed yet, which we replay into a fresh memtable.
func NewEngine(dir string) (*Engine, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	wal, err := OpenWAL(filepath.Join(dir, "wal"))
	if err != nil {
		return nil, err
	}
	e := &Engine{
		dir:       dir,
		mem:       NewMemtable(),
		levels:    make([][]*SSTable, 8),
		walMgr:    wal,
		stopCh:    make(chan struct{}),
		flushCh:   make(chan struct{}, 1),
		compactCh: make(chan struct{}, 1),
	}
	if err := e.loadExistingSSTables(); err != nil {
		return nil, err
	}
	if err := e.replayWAL(); err != nil {
		return nil, err
	}
	e.wg.Add(2)
	go e.flushLoop()
	go e.compactLoop()
	return e, nil
}

func (e *Engine) loadExistingSSTables() error {
	matches, err := filepath.Glob(filepath.Join(e.dir, "sst-*.sst"))
	if err != nil {
		return err
	}
	for _, p := range matches {
		s, err := OpenSSTable(p)
		if err != nil {
			return fmt.Errorf("opening %s: %w", p, err)
		}
		// SSTable filename encodes its level: sst-L0-N.sst, sst-L1-N.sst...
		var lvl, seq uint64
		base := filepath.Base(p)
		if _, err := fmt.Sscanf(base, "sst-L%d-%d.sst", &lvl, &seq); err != nil {
			s.Close()
			continue
		}
		if int(lvl) >= len(e.levels) {
			e.levels = append(e.levels, nil)
		}
		e.levels[lvl] = append(e.levels[lvl], s)
		if seq > e.sstSeq.Load() {
			e.sstSeq.Store(seq)
		}
	}
	// L1+ must be sorted by minKey so reads can binary-search.
	for lvl := 1; lvl < len(e.levels); lvl++ {
		sort.Slice(e.levels[lvl], func(i, j int) bool {
			return string(e.levels[lvl][i].minKey) < string(e.levels[lvl][j].minKey)
		})
	}
	return nil
}

func (e *Engine) replayWAL() error {
	return e.walMgr.Replay(func(op WALOp, key, value []byte) {
		switch op {
		case WALPut:
			e.mem.Put(key, value)
		case WALDelete:
			e.mem.Delete(key)
		}
	})
}

// Put writes a key/value pair durably: WAL append + fsync, then memtable.
// Fsync gives us crash-consistency: on power loss after this call returns,
// the write is recoverable on the next start.
func (e *Engine) Put(key, value []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if err := e.walMgr.Append(WALPut, key, value); err != nil {
		return err
	}
	e.mem.Put(key, value)
	if e.mem.Size() >= memtableFlushThreshold {
		select {
		case e.flushCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// Delete writes a tombstone. The key won't be physically removed until
// compaction sweeps past every level it lives in.
func (e *Engine) Delete(key []byte) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if err := e.walMgr.Append(WALDelete, key, nil); err != nil {
		return err
	}
	e.mem.Delete(key)
	return nil
}

// Get walks the layers newest → oldest:
//   1. active memtable
//   2. immutable memtable (if a flush is in progress)
//   3. L0 SSTables, newest → oldest (L0 files can have overlapping ranges)
//   4. L1+ SSTables, one per level (key ranges within a level don't overlap)
//
// A tombstone at any layer terminates the search.
func (e *Engine) Get(key []byte) ([]byte, bool, error) {
	e.mu.RLock()
	mem := e.mem
	immut := e.immutMem
	levels := e.levels
	e.mu.RUnlock()

	if v, ok, tomb := mem.Get(key); tomb {
		return nil, false, nil
	} else if ok {
		return v, true, nil
	}
	if immut != nil {
		if v, ok, tomb := immut.Get(key); tomb {
			return nil, false, nil
		} else if ok {
			return v, true, nil
		}
	}
	// L0: newest first
	for i := len(levels[0]) - 1; i >= 0; i-- {
		v, ok, tomb, err := levels[0][i].Get(key)
		if err != nil {
			return nil, false, err
		}
		if tomb {
			return nil, false, nil
		}
		if ok {
			return v, true, nil
		}
	}
	for lvl := 1; lvl < len(levels); lvl++ {
		// Binary search within the level since key ranges are non-overlapping.
		ssts := levels[lvl]
		if len(ssts) == 0 {
			continue
		}
		idx := sort.Search(len(ssts), func(i int) bool {
			return string(ssts[i].maxKey) >= string(key)
		})
		if idx >= len(ssts) {
			continue
		}
		v, ok, tomb, err := ssts[idx].Get(key)
		if err != nil {
			return nil, false, err
		}
		if tomb {
			return nil, false, nil
		}
		if ok {
			return v, true, nil
		}
	}
	return nil, false, nil
}

func (e *Engine) flushLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case <-e.flushCh:
			if err := e.flushMemtable(); err != nil {
				// In production: bubble to a supervisor / metric. For now log.
				fmt.Fprintf(os.Stderr, "flush failed: %v\n", err)
			}
		}
	}
}

func (e *Engine) flushMemtable() error {
	e.mu.Lock()
	if e.mem.Size() == 0 {
		e.mu.Unlock()
		return nil
	}
	e.immutMem = e.mem
	e.mem = NewMemtable()
	oldWAL := e.walMgr
	newWAL, err := OpenWAL(filepath.Join(e.dir, fmt.Sprintf("wal-%d", time.Now().UnixNano())))
	if err != nil {
		e.mu.Unlock()
		return err
	}
	e.walMgr = newWAL
	e.mu.Unlock()

	entries := e.immutMem.Iterator()
	seq := e.sstSeq.Add(1)
	path := filepath.Join(e.dir, fmt.Sprintf("sst-L0-%06d.sst", seq))
	sst, err := BuildSSTable(path, entries)
	if err != nil {
		return err
	}

	e.mu.Lock()
	e.levels[0] = append(e.levels[0], sst)
	e.immutMem = nil
	e.mu.Unlock()

	// Old WAL is now redundant (its writes survived to disk in the SSTable).
	_ = oldWAL.Close()
	_ = os.Remove(oldWAL.Path())

	if len(e.levels[0]) >= l0CompactionTrigger {
		select {
		case e.compactCh <- struct{}{}:
		default:
		}
	}
	return nil
}

// compactLoop drives leveled compaction. The simplest viable policy: when L0
// has ≥ 4 files, merge them all into L1, deduping by key and dropping
// tombstones older than any reader (here: just dropping tombstones, since we
// don't have snapshots in v1).
func (e *Engine) compactLoop() {
	defer e.wg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case <-e.compactCh:
			if err := e.compactL0(); err != nil {
				fmt.Fprintf(os.Stderr, "compact failed: %v\n", err)
			}
		}
	}
}

func (e *Engine) compactL0() error {
	e.mu.Lock()
	if len(e.levels[0]) < l0CompactionTrigger {
		e.mu.Unlock()
		return nil
	}
	inputs := append([]*SSTable(nil), e.levels[0]...)
	overlapping := append([]*SSTable(nil), e.levels[1]...)
	e.mu.Unlock()

	// Merge: collect all entries, sort, dedupe (keep highest seqNum), drop
	// tombstones if this is the bottommost level.
	all := make([]entry, 0, 1024)
	for _, s := range append(inputs, overlapping...) {
		entries, err := scanAll(s)
		if err != nil {
			return err
		}
		all = append(all, entries...)
	}
	sort.SliceStable(all, func(i, j int) bool {
		if string(all[i].key) != string(all[j].key) {
			return string(all[i].key) < string(all[j].key)
		}
		return all[i].seqNum > all[j].seqNum
	})
	deduped := all[:0]
	for i, e := range all {
		if i > 0 && string(all[i-1].key) == string(e.key) {
			continue
		}
		if e.tombstone {
			continue // bottommost level → safe to drop
		}
		deduped = append(deduped, e)
	}

	if len(deduped) == 0 {
		// Everything cancelled out. Just drop the L0 files.
		e.mu.Lock()
		for _, s := range inputs {
			_ = s.Close()
			_ = os.Remove(s.Path())
		}
		e.levels[0] = e.levels[0][:0]
		e.mu.Unlock()
		return nil
	}

	seq := e.sstSeq.Add(1)
	path := filepath.Join(e.dir, fmt.Sprintf("sst-L1-%06d.sst", seq))
	newSST, err := BuildSSTable(path, deduped)
	if err != nil {
		return err
	}

	e.mu.Lock()
	for _, s := range inputs {
		_ = s.Close()
		_ = os.Remove(s.Path())
	}
	for _, s := range overlapping {
		_ = s.Close()
		_ = os.Remove(s.Path())
	}
	e.levels[0] = e.levels[0][:0]
	e.levels[1] = []*SSTable{newSST}
	e.mu.Unlock()
	return nil
}

func scanAll(s *SSTable) ([]entry, error) {
	// For simplicity: read the whole data region. A production engine would
	// stream block-by-block to bound memory during compaction.
	data := make([]byte, s.bloomOffset)
	if _, err := s.file.ReadAt(data, 0); err != nil {
		return nil, err
	}
	return parseAllRecords(data)
}

// Close stops background workers and releases all handles.
func (e *Engine) Close() error {
	close(e.stopCh)
	e.wg.Wait()
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, lvl := range e.levels {
		for _, s := range lvl {
			_ = s.Close()
		}
	}
	return e.walMgr.Close()
}
