package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
)

// SSTable file layout:
//
//   [data block 1] [data block 2] ... [data block N]
//   [bloom filter block]
//   [index block]                              # sparse: 1 entry per ~64KB
//   [footer: bloom_offset | index_offset | magic]
//
// Each data record:  varint(keyLen) varint(valLen) keyBytes valBytes tombstoneByte seqNum(8) crc32(4)
//
// Records within a data block are sorted by key. The index block contains the
// FIRST key of each block plus its offset, so point lookups can binary-search
// the index to find the right block, then linear-scan that block (~few KB).

const (
	sstableMagic    = uint64(0x4E494D425553544B) // "NIMBUSTK"
	dataBlockSize   = 64 * 1024
	tsLive          = byte(0x00)
	tsTombstone     = byte(0x01)
)

// SSTable is a read-only handle to an on-disk file.
type SSTable struct {
	path        string
	file        *os.File
	bloom       *BloomFilter
	index       []indexEntry
	indexOffset int64
	bloomOffset int64
	minKey      []byte
	maxKey      []byte
}

type indexEntry struct {
	firstKey []byte
	offset   int64
}

// BuildSSTable writes a sorted iterator of entries to a new SSTable on disk.
// Returns a read handle ready for lookups. Callers should ensure entries are
// sorted by key (memtable.Iterator and compactor merge guarantee this).
func BuildSSTable(path string, entries []entry) (*SSTable, error) {
	if len(entries) == 0 {
		return nil, errors.New("cannot build empty sstable")
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := bufio.NewWriterSize(f, 1<<20)

	bloom := NewBloomFilter(len(entries), 0.01)
	index := []indexEntry{}
	var offset int64
	var blockStart int64
	var blockBytes int

	for i, e := range entries {
		if blockBytes == 0 {
			index = append(index, indexEntry{firstKey: e.key, offset: blockStart})
		}
		n, err := writeRecord(w, e)
		if err != nil {
			return nil, err
		}
		bloom.Add(e.key)
		offset += int64(n)
		blockBytes += n

		// Close the block if it exceeded the target size or this was the last
		// record. Closing means: the next iteration starts a new index entry.
		if blockBytes >= dataBlockSize || i == len(entries)-1 {
			blockStart = offset
			blockBytes = 0
		}
	}

	// Bloom block
	bloomOffset := offset
	bloomBytes := bloom.Encode()
	if err := writeBlock(w, bloomBytes); err != nil {
		return nil, err
	}
	offset += int64(4 + len(bloomBytes)) // 4-byte length prefix

	// Index block
	indexOffset := offset
	var ibuf bytes.Buffer
	if err := binary.Write(&ibuf, binary.LittleEndian, uint32(len(index))); err != nil {
		return nil, err
	}
	for _, ie := range index {
		_ = binary.Write(&ibuf, binary.LittleEndian, uint32(len(ie.firstKey)))
		ibuf.Write(ie.firstKey)
		_ = binary.Write(&ibuf, binary.LittleEndian, ie.offset)
	}
	if err := writeBlock(w, ibuf.Bytes()); err != nil {
		return nil, err
	}

	// Footer
	footer := make([]byte, 24)
	binary.LittleEndian.PutUint64(footer[0:8], uint64(bloomOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(indexOffset))
	binary.LittleEndian.PutUint64(footer[16:24], sstableMagic)
	if _, err := w.Write(footer); err != nil {
		return nil, err
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	if err := f.Sync(); err != nil {
		return nil, err
	}
	f.Close()

	return OpenSSTable(path)
}

func writeRecord(w io.Writer, e entry) (int, error) {
	var buf [binary.MaxVarintLen64 * 2]byte
	n1 := binary.PutUvarint(buf[:], uint64(len(e.key)))
	n2 := binary.PutUvarint(buf[n1:], uint64(len(e.value)))
	header := buf[:n1+n2]

	if _, err := w.Write(header); err != nil {
		return 0, err
	}
	if _, err := w.Write(e.key); err != nil {
		return 0, err
	}
	if _, err := w.Write(e.value); err != nil {
		return 0, err
	}

	tail := make([]byte, 1+8+4)
	if e.tombstone {
		tail[0] = tsTombstone
	} else {
		tail[0] = tsLive
	}
	binary.LittleEndian.PutUint64(tail[1:9], e.seqNum)

	// CRC over keyLen|valLen|key|value|tombstone|seqNum
	crc := crc32.NewIEEE()
	crc.Write(header)
	crc.Write(e.key)
	crc.Write(e.value)
	crc.Write(tail[:9])
	binary.LittleEndian.PutUint32(tail[9:], crc.Sum32())

	if _, err := w.Write(tail); err != nil {
		return 0, err
	}
	return len(header) + len(e.key) + len(e.value) + len(tail), nil
}

func writeBlock(w io.Writer, payload []byte) error {
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(payload)))
	if _, err := w.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err := w.Write(payload)
	return err
}

// OpenSSTable opens an existing SSTable and loads its bloom + index into
// memory. Data blocks stay on disk and are read on demand.
func OpenSSTable(path string) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	stat, _ := f.Stat()
	if stat.Size() < 24 {
		f.Close()
		return nil, fmt.Errorf("sstable %s too small", path)
	}

	footer := make([]byte, 24)
	if _, err := f.ReadAt(footer, stat.Size()-24); err != nil {
		f.Close()
		return nil, err
	}
	magic := binary.LittleEndian.Uint64(footer[16:24])
	if magic != sstableMagic {
		f.Close()
		return nil, fmt.Errorf("bad magic in %s", path)
	}
	bloomOffset := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexOffset := int64(binary.LittleEndian.Uint64(footer[8:16]))

	bloom, err := readBloom(f, bloomOffset)
	if err != nil {
		f.Close()
		return nil, err
	}
	index, err := readIndex(f, indexOffset)
	if err != nil {
		f.Close()
		return nil, err
	}
	s := &SSTable{
		path:        path,
		file:        f,
		bloom:       bloom,
		index:       index,
		indexOffset: indexOffset,
		bloomOffset: bloomOffset,
	}
	if len(index) > 0 {
		s.minKey = append([]byte(nil), index[0].firstKey...)
		s.maxKey = append([]byte(nil), index[len(index)-1].firstKey...)
	}
	return s, nil
}

func readBloom(f *os.File, off int64) (*BloomFilter, error) {
	var lenBuf [4]byte
	if _, err := f.ReadAt(lenBuf[:], off); err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(lenBuf[:])
	payload := make([]byte, size)
	if _, err := f.ReadAt(payload, off+4); err != nil {
		return nil, err
	}
	return DecodeBloom(payload), nil
}

func readIndex(f *os.File, off int64) ([]indexEntry, error) {
	var lenBuf [4]byte
	if _, err := f.ReadAt(lenBuf[:], off); err != nil {
		return nil, err
	}
	size := binary.LittleEndian.Uint32(lenBuf[:])
	payload := make([]byte, size)
	if _, err := f.ReadAt(payload, off+4); err != nil {
		return nil, err
	}
	r := bytes.NewReader(payload)
	var count uint32
	if err := binary.Read(r, binary.LittleEndian, &count); err != nil {
		return nil, err
	}
	out := make([]indexEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		var klen uint32
		if err := binary.Read(r, binary.LittleEndian, &klen); err != nil {
			return nil, err
		}
		k := make([]byte, klen)
		if _, err := io.ReadFull(r, k); err != nil {
			return nil, err
		}
		var off int64
		if err := binary.Read(r, binary.LittleEndian, &off); err != nil {
			return nil, err
		}
		out = append(out, indexEntry{firstKey: k, offset: off})
	}
	return out, nil
}

// Get looks up a key. Returns (value, found, tombstone, err). Callers must
// honor the tombstone flag and STOP searching older SSTables — a tombstone
// means the key has been deleted.
func (s *SSTable) Get(key []byte) ([]byte, bool, bool, error) {
	if s.minKey != nil && (bytes.Compare(key, s.minKey) < 0 || bytes.Compare(key, s.maxKey) > 0) {
		// Outside this SSTable's key range — skip bloom + disk entirely.
		return nil, false, false, nil
	}
	if !s.bloom.Contains(key) {
		return nil, false, false, nil
	}

	// Binary search the index for the LAST block whose firstKey <= key.
	idx := sort.Search(len(s.index), func(i int) bool {
		return bytes.Compare(s.index[i].firstKey, key) > 0
	}) - 1
	if idx < 0 {
		return nil, false, false, nil
	}

	start := s.index[idx].offset
	var end int64
	if idx+1 < len(s.index) {
		end = s.index[idx+1].offset
	} else {
		end = s.bloomOffset
	}

	block := make([]byte, end-start)
	if _, err := s.file.ReadAt(block, start); err != nil {
		return nil, false, false, err
	}
	return scanBlock(block, key)
}

func scanBlock(block, target []byte) ([]byte, bool, bool, error) {
	r := bytes.NewReader(block)
	for r.Len() > 0 {
		klen, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, false, false, err
		}
		vlen, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, false, false, err
		}
		key := make([]byte, klen)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, false, false, err
		}
		val := make([]byte, vlen)
		if _, err := io.ReadFull(r, val); err != nil {
			return nil, false, false, err
		}
		tail := make([]byte, 13)
		if _, err := io.ReadFull(r, tail); err != nil {
			return nil, false, false, err
		}
		cmp := bytes.Compare(key, target)
		if cmp == 0 {
			if tail[0] == tsTombstone {
				return nil, false, true, nil
			}
			return val, true, false, nil
		}
		if cmp > 0 {
			return nil, false, false, nil // sorted file: target is absent
		}
	}
	return nil, false, false, nil
}

// Close releases the file handle.
func (s *SSTable) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}

// Path returns the on-disk path.
func (s *SSTable) Path() string { return s.path }
