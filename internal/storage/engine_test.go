package storage

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func TestEngine_PutGetRoundtrip(t *testing.T) {
	dir := t.TempDir()
	e, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()

	for i := 0; i < 500; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		v := []byte(fmt.Sprintf("v-%04d", i))
		if err := e.Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 500; i++ {
		k := []byte(fmt.Sprintf("k-%04d", i))
		want := []byte(fmt.Sprintf("v-%04d", i))
		got, ok, err := e.Get(k)
		if err != nil || !ok {
			t.Fatalf("get %s: ok=%v err=%v", k, ok, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}

func TestEngine_DeleteTombstone(t *testing.T) {
	dir := t.TempDir()
	e, _ := NewEngine(dir)
	defer e.Close()

	e.Put([]byte("k"), []byte("v1"))
	e.Delete([]byte("k"))
	if _, ok, _ := e.Get([]byte("k")); ok {
		t.Fatalf("expected key to be gone after delete")
	}
}

func TestEngine_CrashRecovery_WALReplay(t *testing.T) {
	dir := t.TempDir()
	e, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	// Write data, but DON'T trigger a flush — these writes only live in
	// WAL + memtable. Then "crash" by closing without graceful shutdown
	// would be ideal, but Close is graceful; simulate by writing few
	// enough keys to stay under the flush threshold, then close, reopen.
	for i := 0; i < 100; i++ {
		e.Put([]byte(fmt.Sprintf("crash-%d", i)), []byte("survives"))
	}
	if err := e.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: WAL replay should reconstruct the memtable.
	e2, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	for i := 0; i < 100; i++ {
		v, ok, _ := e2.Get([]byte(fmt.Sprintf("crash-%d", i)))
		if !ok || !bytes.Equal(v, []byte("survives")) {
			t.Fatalf("WAL replay lost key crash-%d (ok=%v v=%q)", i, ok, v)
		}
	}
}

func TestEngine_PersistsAcrossRestart_AfterFlush(t *testing.T) {
	dir := t.TempDir()
	e, _ := NewEngine(dir)

	// Push enough bytes to trigger at least one flush.
	big := bytes.Repeat([]byte("x"), 1024)
	for i := 0; i < 5000; i++ {
		e.Put([]byte(fmt.Sprintf("k-%05d", i)), big)
	}
	e.Close()

	e2, err := NewEngine(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer e2.Close()
	// Spot-check a few keys.
	for _, i := range []int{0, 1234, 4999} {
		v, ok, _ := e2.Get([]byte(fmt.Sprintf("k-%05d", i)))
		if !ok || !bytes.Equal(v, big) {
			t.Fatalf("key k-%05d lost across restart", i)
		}
	}
	// Verify SSTables exist on disk.
	files, _ := filepath.Glob(filepath.Join(dir, "sst-*.sst"))
	if len(files) == 0 {
		t.Fatalf("expected SSTables on disk after flush, found none")
	}
}
