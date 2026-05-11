package cluster

import (
	"sync"
	"time"
)

// NodeState captures membership data for one node in the cluster.
type NodeState struct {
	ID       string
	Addr     string // host:port for gRPC
	IsLeader bool
	LastSeen time.Time
}

// Membership is the in-process view of the cluster. In production we'd back
// this with a gossip protocol (SWIM) or a coordination service like etcd. For
// v1 we use a static peer list with heartbeat liveness checks — sufficient
// for the 3-node deploy we ship.
type Membership struct {
	mu    sync.RWMutex
	self  string
	nodes map[string]*NodeState
	ring  *Ring
}

func NewMembership(selfID string) *Membership {
	return &Membership{
		self:  selfID,
		nodes: map[string]*NodeState{},
		ring:  NewRing(),
	}
}

func (m *Membership) Self() string { return m.self }

func (m *Membership) Add(id, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nodes[id]; ok {
		m.nodes[id].Addr = addr
		m.nodes[id].LastSeen = time.Now()
		return
	}
	m.nodes[id] = &NodeState{ID: id, Addr: addr, LastSeen: time.Now()}
	m.ring.AddNode(id)
}

func (m *Membership) Remove(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.nodes, id)
	m.ring.RemoveNode(id)
}

func (m *Membership) Heartbeat(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if n, ok := m.nodes[id]; ok {
		n.LastSeen = time.Now()
	}
}

// Snapshot returns a copy of all known nodes. Callers must not mutate the
// returned structs (defensive copies are made).
func (m *Membership) Snapshot() []NodeState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]NodeState, 0, len(m.nodes))
	for _, n := range m.nodes {
		out = append(out, *n)
	}
	return out
}

// Ring exposes the consistent-hash ring for routing decisions.
func (m *Membership) Ring() *Ring { return m.ring }

// SweepDead removes nodes whose last heartbeat is older than `ttl`. Called by
// a periodic timer in the server.
func (m *Membership) SweepDead(ttl time.Duration) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	removed := []string{}
	for id, n := range m.nodes {
		if id == m.self {
			continue
		}
		if now.Sub(n.LastSeen) > ttl {
			delete(m.nodes, id)
			m.ring.RemoveNode(id)
			removed = append(removed, id)
		}
	}
	return removed
}
