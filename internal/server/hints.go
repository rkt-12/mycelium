package server

import (
	"log"
	"slices"
	"sync"
	"time"

	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/store"
)

// DefaultHintLimit caps hints kept per unreachable node.
const DefaultHintLimit = 100_000

// hints is hinted handoff: writes a replica missed while briefly
// unreachable, kept by the coordinator and replayed when it answers again.
// It covers outages too short for the failure detector to change the ring,
// which rebalancing never sees. Longer outages and overflow are covered by
// rebalancing when the node rejoins.
type hints struct {
	limit int

	mu      sync.Mutex
	pending map[string]map[string]store.Entry // node -> key -> newest missed entry
	dropped int
}

func (h *hints) add(node, key string, e store.Entry) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.pending == nil {
		h.pending = map[string]map[string]store.Entry{}
	}
	m := h.pending[node]
	if m == nil {
		m = map[string]store.Entry{}
		h.pending[node] = m
	}
	if cur, ok := m[key]; ok {
		if store.Newer(e, cur) {
			m[key] = e
		}
		return
	}
	if len(m) >= h.limit {
		h.dropped++
		return
	}
	m[key] = e
}

func (h *hints) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.pending {
		n += len(m)
	}
	return n
}

// replayHints tries to deliver every node's hints. Hints for keys the node
// no longer replicates are discarded: rebalancing owns those now.
func (s *Server) replayHints() {
	s.hints.mu.Lock()
	snapshot := map[string][]rpc.Item{}
	for node, m := range s.hints.pending {
		for k, e := range m {
			snapshot[node] = append(snapshot[node], rpc.Item{Key: k, Entry: e})
		}
	}
	s.hints.mu.Unlock()

	for node, items := range snapshot {
		var deliver []rpc.Item
		for _, it := range items {
			if slices.Contains(s.replicas(it.Key), node) {
				deliver = append(deliver, it)
			}
		}
		if len(deliver) > 0 {
			if _, err := s.cl.Bus.Transfer(s.cl.BusAddr(node), deliver); err != nil {
				continue // still unreachable; try next round
			}
			log.Printf("hinted handoff: delivered %d missed writes to %s", len(deliver), node)
		}
		// Forget what was delivered or discarded, unless a newer hint for the
		// same key arrived meanwhile.
		s.hints.mu.Lock()
		m := s.hints.pending[node]
		for _, it := range items {
			if cur, ok := m[it.Key]; ok && !store.Newer(cur, it.Entry) {
				delete(m, it.Key)
			}
		}
		if len(m) == 0 {
			delete(s.hints.pending, node)
		}
		s.hints.mu.Unlock()
	}
}

// maintain replays hints and periodically cleans up orphans: keys this node
// holds but does not replicate. Orphans appear when a node with a stale ring
// writes to an old replica after that replica's handoff, or when a handoff
// drop loses a race with a newer write. Rebalancing a ring against itself
// pushes such keys to their real replicas and drops them here.
// shortcut: the cleanup scans every key each interval; with millions of
// keys, track keys written outside their replica set instead.
func (s *Server) maintain(hintEvery, cleanupEvery time.Duration) {
	ht := time.NewTicker(hintEvery)
	defer ht.Stop()
	ct := time.NewTicker(cleanupEvery)
	defer ct.Stop()
	for {
		select {
		case <-ht.C:
			s.replayHints()
		case <-ct.C:
			r := s.ring.Load()
			s.rebalance(r, r)
		case <-s.done:
			return
		}
	}
}
