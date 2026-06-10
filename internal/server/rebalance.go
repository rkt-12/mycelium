package server

import (
	"log"
	"slices"
	"sync"
	"time"

	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/store"
)

// rebalanceAttempts bounds transfer retries (about 7s of backoff in total).
const rebalanceAttempts = 8

// SetMembers rebuilds the ring from the live members and rebalances in the
// background. Requests in flight finish on the old ring; new ones use the
// new one immediately.
func (s *Server) SetMembers(alive []string) {
	next := ring.New(alive, s.cl.VNodes)
	prev := s.setRing(next)
	s.rebalanceWG.Add(1)
	go func() {
		defer s.rebalanceWG.Done()
		s.rebalance(prev, next)
		s.extendHandoff() // other nodes may still be streaming to us
	}()
}

// setRing installs next and opens a handoff window in which reads also
// consult the previous ring. It does not move any data.
func (s *Server) setRing(next *ring.Ring) (prev *ring.Ring) {
	prev = s.ring.Swap(next)
	s.prevRing.Store(prev)
	s.extendHandoff()
	return prev
}

func (s *Server) extendHandoff() {
	s.handoffUntil.Store(s.st.Now() + s.cl.HandoffWindow.Milliseconds())
}

// rebalance hands this node's entries to nodes that became their replicas
// between old and next. It covers both directions of membership change:
//   - a node joined or came back: it is a new replica for some keys, and
//     the nodes already holding them push them to it;
//   - a node died: the next node on the ring is a new replica for its keys,
//     and the survivors push them there, restoring the replica count.
//
// Keys this node no longer replicates are pushed to all their new replicas
// and then dropped. Every holder pushes, so a key is delivered even if one
// holder fails; last-write-wins makes the duplicates harmless.
func (s *Server) rebalance(old, next *ring.Ring) {
	s.rebalanceMu.Lock()
	defer s.rebalanceMu.Unlock()

	type leaving struct {
		version int64
		targets []string
	}
	batches := map[string][]rpc.Item{}
	drop := map[string]leaving{}
	now := s.st.Now()
	s.st.Range(func(k string, e store.Entry) bool {
		if !e.Deleted && !e.Live(now) {
			return true // expired: let the sweeper have it
		}
		reps := next.Replicas(k, s.cl.Replicas)
		var targets []string
		if slices.Contains(reps, s.cl.Self) {
			was := old.Replicas(k, s.cl.Replicas)
			for _, n := range reps {
				if n != s.cl.Self && !slices.Contains(was, n) {
					targets = append(targets, n)
				}
			}
		} else {
			targets = reps
			drop[k] = leaving{e.Version, reps}
		}
		for _, n := range targets {
			batches[n] = append(batches[n], rpc.Item{Key: k, Entry: e})
		}
		return true
	})
	if len(batches) == 0 && len(drop) == 0 {
		return
	}

	// Retry failed transfers: a node that just came back may not take
	// connections for a moment. Without retries this node would keep keys it
	// no longer replicates until the next ring change.
	failed := map[string]bool{}
	for node := range batches {
		failed[node] = true
	}
	for attempt := 0; len(failed) > 0 && attempt < rebalanceAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(min(50*time.Millisecond<<attempt, 2*time.Second)):
			case <-s.done:
				return
			}
			if s.ring.Load() != next {
				return // superseded: the next rebalance starts from what we still hold
			}
		}
		var mu sync.Mutex
		var wg sync.WaitGroup
		for node := range failed {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, err := s.cl.Bus.Transfer(s.cl.BusAddr(node), batches[node])
				mu.Lock()
				defer mu.Unlock()
				if err == nil {
					delete(failed, node)
				} else if attempt == rebalanceAttempts-1 {
					log.Printf("rebalance: giving up on %d entries for %s: %v", len(batches[node]), node, err)
				}
			}()
		}
		wg.Wait()
	}

	dropped := 0
	for k, l := range drop {
		if !slices.ContainsFunc(l.targets, func(n string) bool { return failed[n] }) && s.st.Drop(k, l.version) {
			dropped++
		}
	}
	sent := 0
	for _, items := range batches {
		sent += len(items)
	}
	log.Printf("rebalance: sent %d entries to %d nodes, handed off %d keys", sent, len(batches), dropped)
}

// WaitRebalanced blocks until rebalances started so far have finished.
func (s *Server) WaitRebalanced() { s.rebalanceWG.Wait() }
