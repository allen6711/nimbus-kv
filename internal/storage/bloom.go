package storage

import (
	"encoding/binary"
	"hash/fnv"
	"math"
)

// BloomFilter is a fixed-size probabilistic set. Used per-SSTable to short-
// circuit point lookups: if Contains(key) is false, the key is definitively
// not in this SSTable, so we skip the disk read entirely.
//
// Sized for ~1% false positive rate at the configured capacity.
type BloomFilter struct {
	bits  []uint64
	m     uint64 // bit count
	k     uint64 // hash count
}

// NewBloomFilter builds a filter sized for `n` expected items at a target
// false-positive rate `p` (e.g. 0.01 = 1%).
func NewBloomFilter(n int, p float64) *BloomFilter {
	if n <= 0 {
		n = 1
	}
	m := uint64(math.Ceil(-float64(n) * math.Log(p) / (math.Ln2 * math.Ln2)))
	k := uint64(math.Ceil(float64(m) / float64(n) * math.Ln2))
	if k < 1 {
		k = 1
	}
	words := (m + 63) / 64
	return &BloomFilter{
		bits: make([]uint64, words),
		m:    words * 64,
		k:    k,
	}
}

// hashes generates k independent hash values from two base hashes — a standard
// optimization called "double hashing". Avoids running k separate hash
// functions on the same input.
func (b *BloomFilter) hashes(key []byte) (uint64, uint64) {
	h := fnv.New64a()
	h.Write(key)
	h1 := h.Sum64()
	h.Write([]byte{0x9e, 0x37, 0x79, 0xb9}) // arbitrary salt for h2
	h2 := h.Sum64()
	return h1, h2
}

func (b *BloomFilter) Add(key []byte) {
	h1, h2 := b.hashes(key)
	for i := uint64(0); i < b.k; i++ {
		bit := (h1 + i*h2) % b.m
		b.bits[bit/64] |= 1 << (bit % 64)
	}
}

func (b *BloomFilter) Contains(key []byte) bool {
	h1, h2 := b.hashes(key)
	for i := uint64(0); i < b.k; i++ {
		bit := (h1 + i*h2) % b.m
		if b.bits[bit/64]&(1<<(bit%64)) == 0 {
			return false
		}
	}
	return true
}

// Encode serializes the filter for SSTable storage.
func (b *BloomFilter) Encode() []byte {
	out := make([]byte, 16+len(b.bits)*8)
	binary.LittleEndian.PutUint64(out[0:8], b.m)
	binary.LittleEndian.PutUint64(out[8:16], b.k)
	for i, w := range b.bits {
		binary.LittleEndian.PutUint64(out[16+i*8:], w)
	}
	return out
}

// DecodeBloom rehydrates a filter from disk.
func DecodeBloom(raw []byte) *BloomFilter {
	b := &BloomFilter{
		m: binary.LittleEndian.Uint64(raw[0:8]),
		k: binary.LittleEndian.Uint64(raw[8:16]),
	}
	words := (raw[16:])
	b.bits = make([]uint64, len(words)/8)
	for i := range b.bits {
		b.bits[i] = binary.LittleEndian.Uint64(words[i*8 : i*8+8])
	}
	return b
}
