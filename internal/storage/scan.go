package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

// parseAllRecords walks every record in a data region. Used during compaction
// to read the entire contents of an SSTable.
func parseAllRecords(data []byte) ([]entry, error) {
	r := bytes.NewReader(data)
	out := make([]entry, 0, 1024)
	for r.Len() > 0 {
		startLen := r.Len()
		klen, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		vlen, err := binary.ReadUvarint(r)
		if err != nil {
			return nil, err
		}
		headerLen := startLen - r.Len()
		key := make([]byte, klen)
		if _, err := io.ReadFull(r, key); err != nil {
			return nil, err
		}
		val := make([]byte, vlen)
		if _, err := io.ReadFull(r, val); err != nil {
			return nil, err
		}
		tail := make([]byte, 13)
		if _, err := io.ReadFull(r, tail); err != nil {
			return nil, err
		}
		// Verify CRC. A bad CRC is a corruption signal — for v1 we fail
		// loudly; v2 might skip and continue if the engine is tolerant.
		crc := crc32.NewIEEE()
		// We need the original header bytes; reconstruct via Sscan-of-bytes
		// is fragile, so just rewrite them.
		var hbuf [binary.MaxVarintLen64 * 2]byte
		n1 := binary.PutUvarint(hbuf[:], klen)
		n2 := binary.PutUvarint(hbuf[n1:], vlen)
		_ = headerLen // headerLen kept for symmetry; varint always reproduces same bytes
		crc.Write(hbuf[:n1+n2])
		crc.Write(key)
		crc.Write(val)
		crc.Write(tail[:9])
		expected := binary.LittleEndian.Uint32(tail[9:])
		if crc.Sum32() != expected {
			return nil, fmt.Errorf("crc mismatch on key %q", key)
		}

		e := entry{
			key:    key,
			value:  val,
			seqNum: binary.LittleEndian.Uint64(tail[1:9]),
		}
		if tail[0] == tsTombstone {
			e.tombstone = true
		}
		out = append(out, e)
	}
	return out, nil
}
