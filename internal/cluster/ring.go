// Package cluster implements consistent-hash sharding and node membership.
//
// Consistent hashing maps both nodes and keys onto a 64-bit ring. For each
// physical node we register `virtualNodes` virtual replicas at hashed
// positions, then a key's owner is the next virtual node clockwise from the
// key's hash. Virtual nodes smooth out the load distribution (without them,
// removing one of N nodes shifts ~1/N of the keys to a single neighbor).
package cluster

import (
	"hash/fnv"
	"sort"
	"sync"
)

const defaultVirtualNodes = 64

// Ring is a thread-safe consistent-hash ring.
type Ring struct {
	mu       sync.RWMutex
	vnodes   []vnode
	vPerNode int
	nodes    map[string]struct{}
}

type vnode struct {
	hash   uint64
	nodeID string
}

func NewRing() *Ring {
	return &Ring{
		vPerNode: defaultVirtualNodes,
		nodes:    map[string]struct{}{},
	}
}

func (r *Ring) AddNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[nodeID]; ok {
		return
	}
	r.nodes[nodeID] = struct{}{}
	for i := 0; i < r.vPerNode; i++ {
		r.vnodes = append(r.vnodes, vnode{
			hash:   hashString(virtualName(nodeID, i)),
			nodeID: nodeID,
		})
	}
	sort.Slice(r.vnodes, func(i, j int) bool {
		return r.vnodes[i].hash < r.vnodes[j].hash
	})
}

func (r *Ring) RemoveNode(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.nodes[nodeID]; !ok {
		return
	}
	delete(r.nodes, nodeID)
	out := r.vnodes[:0]
	for _, v := range r.vnodes {
		if v.nodeID != nodeID {
			out = append(out, v)
		}
	}
	r.vnodes = out
}

// Owner returns the node that owns `key`.
func (r *Ring) Owner(key []byte) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.vnodes) == 0 {
		return ""
	}
	h := hashBytes(key)
	idx := sort.Search(len(r.vnodes), func(i int) bool {
		return r.vnodes[i].hash >= h
	})
	if idx == len(r.vnodes) {
		idx = 0 // wrap around the ring
	}
	return r.vnodes[idx].nodeID
}

// Replicas returns the next `n` distinct owners clockwise from the key's
// position. Used to select which followers hold a replica of each shard.
func (r *Ring) Replicas(key []byte, n int) []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.vnodes) == 0 || n == 0 {
		return nil
	}
	h := hashBytes(key)
	idx := sort.Search(len(r.vnodes), func(i int) bool {
		return r.vnodes[i].hash >= h
	})
	if idx == len(r.vnodes) {
		idx = 0
	}
	seen := map[string]bool{}
	out := make([]string, 0, n)
	for i := 0; i < len(r.vnodes) && len(out) < n; i++ {
		v := r.vnodes[(idx+i)%len(r.vnodes)]
		if !seen[v.nodeID] {
			seen[v.nodeID] = true
			out = append(out, v.nodeID)
		}
	}
	return out
}

// Nodes returns a snapshot of currently-registered node IDs.
func (r *Ring) Nodes() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.nodes))
	for n := range r.nodes {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func hashBytes(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

func hashString(s string) uint64 {
	return hashBytes([]byte(s))
}

func virtualName(nodeID string, i int) string {
	return nodeID + "#v" + itoa(i)
}

// itoa avoids importing strconv just for one call.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
