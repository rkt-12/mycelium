package test

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
)

type proc struct {
	addr string
	cmd  *exec.Cmd
	cl   *client
	bin  string
	args []string
}

func (p *proc) kill() {
	p.cmd.Process.Kill()
	p.cmd.Wait()
}

// restart starts a fresh process (empty store) on the same address.
func (p *proc) restart(t *testing.T) {
	t.Helper()
	p.cmd = startNode(t, p.bin, p.addr, p.args...)
	p.cl = dial(t, p.addr)
}

// startReplicated runs n real node processes with the given replica count
// and any extra node flags.
func startReplicated(t *testing.T, n, replicas int, extra ...string) ([]*proc, *ring.Ring) {
	t.Helper()
	bin := buildNode(t)
	addrs := make([]string, n)
	for i := range addrs {
		addrs[i] = freeAddr(t)
	}
	peers := strings.Join(addrs, ",")
	procs := make([]*proc, n)
	args := []string{"-peers", peers, "-replicas", strconv.Itoa(replicas), "-peer-timeout", "200ms",
		"-probe-interval", "50ms", "-suspect-timeout", "300ms", "-cleanup-interval", "500ms"}
	args = append(args, extra...)
	for i, a := range addrs {
		cmd := startNode(t, bin, a, args...)
		procs[i] = &proc{a, cmd, dial(t, a), bin, args}
	}
	waitConverged(t, addrs)
	return procs, ring.New(addrs, ring.DefaultVNodes)
}

// waitConverged blocks until every node sees every other node alive, as a
// real cluster would before taking traffic. Nodes start one by one, so early
// ones briefly suspect peers that are not up yet.
func waitConverged(t *testing.T, addrs []string) {
	t.Helper()
	bus := rpc.NewClients(200 * time.Millisecond)
	defer bus.Close()
	waitUntil(t, 10*time.Second, "membership to converge", func() bool {
		for _, a := range addrs {
			for _, b := range addrs {
				if s, ok := stateSeenBy(bus, a, b); a != b && (!ok || s != membership.Alive) {
					return false
				}
			}
		}
		return true
	})
}

// Every key is readable from every surviving node after one node is killed
// with SIGKILL: no graceful shutdown, no warning.
func TestReadsSurviveKilledNode(t *testing.T) {
	procs, rg := startReplicated(t, 3, 2)
	const n = 300
	for i := 0; i < n; i++ {
		if got := procs[i%3].cl.do(t, "SET", fmt.Sprint("k", i), fmt.Sprint("v", i)); got != "+OK" {
			t.Fatalf("SET k%d = %q", i, got)
		}
	}
	// Eventual mode acknowledges a write once one replica has it; a replica
	// that missed it during a blip catches up through hinted handoff. Wait
	// for full replication: this test is about losing a replicated primary.
	bus := rpc.NewClients(500 * time.Millisecond)
	defer bus.Close()
	all := addrsOf(procs)
	waitUntil(t, 5*time.Second, "every key on 2 nodes", func() bool {
		for i := 0; i < n; i++ {
			if len(copiesOf(bus, all, fmt.Sprint("k", i))) < 2 {
				return false
			}
		}
		return true
	})
	victim := procs[0]
	victim.kill()

	ownedByVictim := 0
	for i := 0; i < n; i++ {
		k := fmt.Sprint("k", i)
		if rg.Owner(k) == victim.addr {
			ownedByVictim++
		}
		for _, p := range procs[1:] {
			if got := p.cl.do(t, "GET", k); got != fmt.Sprint("v", i) {
				t.Fatalf("GET %s via %s after killing %s = %q", k, p.addr, victim.addr, got)
			}
		}
	}
	t.Logf("all %d keys readable; %d of them had the killed node as primary", n, ownedByVictim)
	if ownedByVictim == 0 {
		t.Fatal("test proves nothing: victim owned no keys")
	}
}

// Writes and deletes keep working with a node down.
func TestWritesSurviveKilledNode(t *testing.T) {
	procs, _ := startReplicated(t, 3, 2)
	procs[2].kill()
	for i := 0; i < 100; i++ {
		k := fmt.Sprint("k", i)
		if got := procs[i%2].cl.do(t, "SET", k, "v"); got != "+OK" {
			t.Fatalf("SET %s with a node down = %q", k, got)
		}
		if got := procs[(i+1)%2].cl.do(t, "GET", k); got != "v" {
			t.Fatalf("GET %s = %q", k, got)
		}
		if got := procs[i%2].cl.do(t, "DEL", k); got != ":1" {
			t.Fatalf("DEL %s = %q", k, got)
		}
	}
}

// Both replicas of a key hold the same absolute deadline, and the key
// disappears from both at that deadline.
func TestTTLConsistentAcrossReplicas(t *testing.T) {
	procs, rg := startReplicated(t, 3, 2)
	bus := rpc.NewClients(time.Second)
	defer bus.Close()

	const ttl = 2 * time.Second
	keys := make([]string, 30)
	for i := range keys {
		keys[i] = fmt.Sprint("session", i)
		procs[i%3].cl.do(t, "SET", keys[i], "x", "PX", fmt.Sprint(ttl.Milliseconds()))
	}
	written := time.Now()
	// Every copy of a key, wherever membership placed it, carries the same
	// absolute deadline. A copy that missed the write during a blip arrives
	// by hinted handoff, so wait for two copies before comparing.
	deadlinesOf := func(k string) []int64 {
		var out []int64
		for _, p := range procs {
			if e, found, err := bus.Get(cluster.BusAddr(p.addr), k); err == nil && found {
				out = append(out, e.ExpireAt)
			}
		}
		return out
	}
	for _, k := range keys {
		var deadlines []int64
		waitUntil(t, ttl/2, k+" to have 2 copies", func() bool {
			deadlines = deadlinesOf(k)
			return len(deadlines) >= 2
		})
		for _, d := range deadlines[1:] {
			if d != deadlines[0] {
				t.Fatalf("%s copies disagree on deadline: %v", k, deadlines)
			}
		}
	}
	time.Sleep(time.Until(written.Add(ttl + 200*time.Millisecond)))
	// Kill the primary of the first key: the replica must not serve it either.
	victim := rg.Owner(keys[0])
	for _, p := range procs {
		if p.addr == victim {
			p.kill()
		}
	}
	for _, p := range procs {
		if p.addr == victim {
			continue
		}
		for _, k := range keys {
			if got := p.cl.do(t, "GET", k); got != "$-1" {
				t.Fatalf("%s readable via %s after its TTL: %q", k, p.addr, got)
			}
		}
	}
}
