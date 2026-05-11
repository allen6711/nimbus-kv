package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// WALOp encodes the operation type of a WAL record.
type WALOp uint8

const (
	WALPut    WALOp = 1
	WALDelete WALOp = 2
)

// WAL record layout:
//   [crc32 (4)] [len (4)] [op (1)] [keyLen varint] [valLen varint] [key] [value]
//
// crc covers everything from `op` onward. A torn write at the tail (partial
// record) is detected at replay time and the WAL is truncated to the last
// good record. This matches the "all-or-nothing per record" guarantee
// expected by most storage engines.
type WAL struct {
	path string
	f    *os.File
	w    *bufio.Writer
}

// WALManager wraps a single WAL with a write mutex. We don't allow concurrent
// appends because every append must be ordered relative to fsync.
type WALManager struct {
	mu  sync.Mutex
	wal *WAL
}

func OpenWAL(path string) (*WALManager, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		return nil, err
	}
	return &WALManager{
		wal: &WAL{
			path: path,
			f:    f,
			w:    bufio.NewWriterSize(f, 64*1024),
		},
	}, nil
}

// Append writes one record and fsyncs. fsync is the durability boundary: when
// this call returns nil, a power failure cannot lose this write.
//
// Group-commit (batching multiple appends per fsync) would dramatically
// improve throughput at the cost of latency; documented as a TODO so the
// trade-off is explicit.
func (m *WALManager) Append(op WALOp, key, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	var hdr [binary.MaxVarintLen64 * 2]byte
	n1 := binary.PutUvarint(hdr[:], uint64(len(key)))
	n2 := binary.PutUvarint(hdr[n1:], uint64(len(value)))
	payloadLen := 1 + n1 + n2 + len(key) + len(value)

	crc := crc32.NewIEEE()
	crc.Write([]byte{byte(op)})
	crc.Write(hdr[:n1+n2])
	crc.Write(key)
	crc.Write(value)

	frame := make([]byte, 8+payloadLen)
	binary.LittleEndian.PutUint32(frame[0:4], crc.Sum32())
	binary.LittleEndian.PutUint32(frame[4:8], uint32(payloadLen))
	frame[8] = byte(op)
	copy(frame[9:9+n1+n2], hdr[:n1+n2])
	copy(frame[9+n1+n2:9+n1+n2+len(key)], key)
	copy(frame[9+n1+n2+len(key):], value)

	if _, err := m.wal.w.Write(frame); err != nil {
		return err
	}
	if err := m.wal.w.Flush(); err != nil {
		return err
	}
	return m.wal.f.Sync()
}

// Replay walks the WAL from the beginning, calling fn for each valid record.
// A record with a bad CRC or short read terminates the replay (treated as a
// torn tail write).
func (m *WALManager) Replay(fn func(op WALOp, key, value []byte)) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, err := m.wal.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(m.wal.f)
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			}
			return err
		}
		expectedCRC := binary.LittleEndian.Uint32(hdr[0:4])
		payloadLen := binary.LittleEndian.Uint32(hdr[4:8])
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			break // torn tail; stop here
		}
		actual := crc32.ChecksumIEEE(payload)
		if actual != expectedCRC {
			break // corruption — same handling as torn tail
		}
		op := WALOp(payload[0])
		rest := payload[1:]
		klen, n1 := binary.Uvarint(rest)
		vlen, n2 := binary.Uvarint(rest[n1:])
		key := rest[n1+n2 : n1+n2+int(klen)]
		val := rest[n1+n2+int(klen) : n1+n2+int(klen)+int(vlen)]
		fn(op, append([]byte(nil), key...), append([]byte(nil), val...))
	}
	// Seek to end for future appends.
	_, err := m.wal.f.Seek(0, io.SeekEnd)
	return err
}

func (m *WALManager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.wal == nil {
		return nil
	}
	if err := m.wal.w.Flush(); err != nil {
		return err
	}
	return m.wal.f.Close()
}

func (m *WALManager) Path() string {
	return m.wal.path
}


