package test

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
)

// copiesOf returns which of nodes hold a live copy of key, asked over the bus.
func copiesOf(bus *rpc.Clients, nodes []string, key string) []string {
	var out []string
	now := time.Now().UnixMilli()
	for _, n := range nodes {
		if e, found, err := bus.Get(cluster.BusAddr(n), key); err == nil && found && e.Live(now) {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

// placedExactly reports whether every key sits on exactly its replicas
// under the ring of members, and nowhere else among them.
func placedExactly(bus *rpc.Clients, members []string, keys []string) (bool, string) {
	rg := ring.New(members, ring.DefaultVNodes)
	for _, k := range keys {
		want := rg.Replicas(k, 2)
		slices.Sort(want)
		if got := copiesOf(bus, members, k); !slices.Equal(got, want) {
			return false, fmt.Sprintf("%s on %v, want %v", k, got, want)
		}
	}
	return true, ""
}

func waitPlaced(t *testing.T, bus *rpc.Clients, members, keys []string, what string) time.Duration {
	t.Helper()
	var last string
	start := time.Now()
	for {
		ok, why := placedExactly(bus, members, keys)
		if ok {
			return time.Since(start)
		}
		last = why
		if time.Since(start) > 10*time.Second {
			t.Fatalf("%s: keys never settled, e.g. %s", what, last)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func addrsOf(procs []*proc) []string {
	out := make([]string, len(procs))
	for i, p := range procs {
		out[i] = p.addr
	}
	return out
}

func writeKeys(t *testing.T, procs []*proc, n int) []string {
	t.Helper()
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprint("k", i)
		if got := procs[i%len(procs)].cl.do(t, "SET", keys[i], "v"+keys[i]); got != "+OK" {
			t.Fatalf("SET %s = %q", keys[i], got)
		}
	}
	return keys
}

// Kill a node: survivors restore two copies of every key. Restart it empty:
// it gets back exactly its share, and the temporary copies are handed off.
func TestKilledNodeRestartsAndRecoversItsShare(t *testing.T) {
	procs, _ := startReplicated(t, 4, 2)
	bus := rpc.NewClients(500 * time.Millisecond)
	defer bus.Close()
	keys := writeKeys(t, procs, 400)
	all := addrsOf(procs)
	victim := procs[2]
	survivors := slices.DeleteFunc(slices.Clone(all), func(a string) bool { return a == victim.addr })

	victim.kill()
	took := waitPlaced(t, bus, survivors, keys, "re-replication after death")
	t.Logf("2 copies of every key restored on survivors %v after the kill", took.Round(time.Millisecond))

	victim.restart(t)
	took = waitPlaced(t, bus, all, keys, "rebalance after restart")
	t.Logf("restarted node got its share back, extra copies handed off, %v after restart", took.Round(time.Millisecond))

	for _, p := range procs {
		for _, k := range keys {
			if got := p.cl.do(t, "GET", k); got != "v"+k {
				t.Fatalf("GET %s via %s = %q", k, p.addr, got)
			}
		}
	}
}

// A node that is in nobody's config joins through gossip and receives its
// share of existing keys.
func TestNewNodeJoinsAndReceivesItsShare(t *testing.T) {
	procs, _ := startReplicated(t, 3, 2)
	bus := rpc.NewClients(500 * time.Millisecond)
	defer bus.Close()
	keys := writeKeys(t, procs, 400)

	newAddr := freeAddr(t)
	seeds := strings.Join(append(addrsOf(procs)[:1], newAddr), ",") // knows one seed only
	args := slices.Clone(procs[0].args)
	args[1] = seeds // replace -peers value
	startNode(t, procs[0].bin, newAddr, args...)
	newcomer := &proc{addr: newAddr, cl: dial(t, newAddr)}

	all := append(addrsOf(procs), newAddr)
	waitConverged(t, all)
	took := waitPlaced(t, bus, all, keys, "rebalance after join")

	rg := ring.New(all, ring.DefaultVNodes)
	share := 0
	for _, k := range keys {
		if slices.Contains(rg.Replicas(k, 2), newAddr) {
			share++
		}
	}
	t.Logf("new node received %d of %d keys in %v", share, len(keys), took.Round(time.Millisecond))
	for _, k := range keys {
		if got := newcomer.cl.do(t, "GET", k); got != "v"+k {
			t.Fatalf("GET %s via new node = %q", k, got)
		}
	}
}

// Reads issued throughout a node's kill, death, restart and rebalance all
// succeed with the right value.
func TestNoReadErrorsWhileNodeRejoins(t *testing.T) {
	procs, _ := startReplicated(t, 4, 2)
	keys := writeKeys(t, procs, 200)
	victim := procs[0]
	readers := procs[1:]

	var ops, failures atomic.Int64
	var firstErr atomic.Value
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w, p := range readers {
		cl := dial(t, p.addr)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := keys[i%len(keys)]
				got := cl.doNoFail("GET " + k)
				ops.Add(1)
				if got != "v"+k {
					failures.Add(1)
					firstErr.CompareAndSwap(nil, fmt.Sprintf("%s via %s: %q", k, p.addr, got))
				}
			}
		}()
	}

	bus := rpc.NewClients(200 * time.Millisecond)
	defer bus.Close()
	seen := func(want membership.State) func() bool {
		return func() bool {
			s, ok := stateSeenBy(bus, readers[0].addr, victim.addr)
			return ok && s == want
		}
	}
	time.Sleep(200 * time.Millisecond)
	victim.kill()
	waitUntil(t, 5*time.Second, "victim dead", seen(membership.Dead))
	time.Sleep(300 * time.Millisecond)
	victim.restart(t)
	waitUntil(t, 5*time.Second, "victim alive", seen(membership.Alive))
	time.Sleep(500 * time.Millisecond) // reads continue through the rebalance
	close(stop)
	wg.Wait()

	t.Logf("%d reads across kill and rejoin, %d failed", ops.Load(), failures.Load())
	if failures.Load() > 0 {
		t.Fatalf("%d reads failed, first: %v", failures.Load(), firstErr.Load())
	}
}
