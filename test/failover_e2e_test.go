package test

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/rpc"
)

// stateSeenBy asks node (over its bus) how it sees target. A Ping with no
// gossip changes nothing and returns the node's full membership view.
func stateSeenBy(bus *rpc.Clients, node, target string) (membership.State, bool) {
	view, err := bus.Ping(cluster.BusAddr(node), nil)
	if err != nil {
		return 0, false
	}
	for _, m := range view {
		if m.Addr == target {
			return m.State, true
		}
	}
	return 0, false
}

func waitUntil(t *testing.T, limit time.Duration, what string, cond func() bool) time.Duration {
	t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > limit {
			t.Fatalf("timed out after %v waiting for %s", limit, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return time.Since(start)
}

// A SIGKILLed node is detected by every survivor through SWIM, and comes
// back into everyone's view when restarted on the same address.
func TestKilledNodeDetectedAndRejoins(t *testing.T) {
	procs, _ := startReplicated(t, 4, 2)
	bus := rpc.NewClients(200 * time.Millisecond)
	defer bus.Close()
	victim := procs[1]

	victim.kill()
	took := waitUntil(t, 5*time.Second, "all survivors to mark the victim dead", func() bool {
		for _, p := range procs {
			if p == victim {
				continue
			}
			if s, ok := stateSeenBy(bus, p.addr, victim.addr); !ok || s != membership.Dead {
				return false
			}
		}
		return true
	})
	t.Logf("killed node declared dead cluster-wide in %v", took.Round(time.Millisecond))

	victim.restart(t)
	took = waitUntil(t, 5*time.Second, "all nodes to see the restarted node alive", func() bool {
		for _, p := range procs {
			if p == victim {
				continue
			}
			if s, ok := stateSeenBy(bus, p.addr, victim.addr); !ok || s != membership.Alive {
				return false
			}
		}
		return true
	})
	t.Logf("restarted node accepted back in %v", took.Round(time.Millisecond))
}

// Clients hammering the survivors see zero errors while a node is killed,
// detected, and routed around.
func TestNoErrorsDuringFailover(t *testing.T) {
	procs, _ := startReplicated(t, 4, 2)
	const nkeys = 200
	for i := 0; i < nkeys; i++ {
		procs[i%4].cl.do(t, "SET", fmt.Sprint("k", i), fmt.Sprint("v", i))
	}
	victim := procs[3]
	survivors := procs[:3]

	var ops, failures atomic.Int64
	var firstErr atomic.Value
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w, p := range survivors {
		cl := dial(t, p.addr) // own connection per worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := w; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				k := i % nkeys
				var got string
				if i%4 == 0 {
					got = cl.doNoFail(fmt.Sprintf("SET k%d v%d", k, k))
				} else {
					got = cl.doNoFail(fmt.Sprintf("GET k%d", k))
				}
				ops.Add(1)
				if got != "+OK" && got != fmt.Sprint("v", k) {
					failures.Add(1)
					firstErr.CompareAndSwap(nil, fmt.Sprintf("k%d: %q", k, got))
				}
			}
		}()
	}

	time.Sleep(300 * time.Millisecond)
	victim.kill()
	bus := rpc.NewClients(200 * time.Millisecond)
	defer bus.Close()
	waitUntil(t, 5*time.Second, "victim marked dead", func() bool {
		s, ok := stateSeenBy(bus, survivors[0].addr, victim.addr)
		return ok && s == membership.Dead
	})
	time.Sleep(300 * time.Millisecond) // keep traffic flowing on the rebuilt ring
	close(stop)
	wg.Wait()

	t.Logf("%d requests across the kill, %d failed", ops.Load(), failures.Load())
	if failures.Load() > 0 {
		t.Fatalf("%d requests failed, first: %v", failures.Load(), firstErr.Load())
	}
}

// doNoFail sends an inline command and returns the reply, or the error text,
// without calling t.Fatal (it runs in worker goroutines).
func (cl *client) doNoFail(inline string) string {
	cl.c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := cl.c.Write([]byte(inline + "\r\n")); err != nil {
		return "write: " + err.Error()
	}
	line, err := cl.r.ReadString('\n')
	if err != nil {
		return "read: " + err.Error()
	}
	line = strings.TrimSuffix(line, "\r\n")
	if strings.HasPrefix(line, "$") && line != "$-1" {
		body, err := cl.r.ReadString('\n')
		if err != nil {
			return "read: " + err.Error()
		}
		return strings.TrimSuffix(body, "\r\n")
	}
	return line
}
