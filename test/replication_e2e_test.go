package test

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
)

type proc struct {
	addr string
	cmd  *exec.Cmd
	cl   *client
}

// startReplicated runs n real node processes with the given replica count.
func startReplicated(t *testing.T, n, replicas int) ([]*proc, *ring.Ring) {
	t.Helper()
	bin := buildNode(t)
	addrs := make([]string, n)
	for i := range addrs {
		addrs[i] = freeAddr(t)
	}
	peers := strings.Join(addrs, ",")
	procs := make([]*proc, n)
	for i, a := range addrs {
		cmd := startNode(t, bin, a, "-peers", peers, "-replicas", strconv.Itoa(replicas), "-peer-timeout", "200ms")
		procs[i] = &proc{a, cmd, dial(t, a)}
	}
	return procs, ring.New(addrs, ring.DefaultVNodes)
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
	victim := procs[0]
	victim.cmd.Process.Kill()
	victim.cmd.Wait()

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
	procs[2].cmd.Process.Kill()
	procs[2].cmd.Wait()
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

	keys := make([]string, 30)
	for i := range keys {
		keys[i] = fmt.Sprint("session", i)
		procs[i%3].cl.do(t, "SET", keys[i], "x", "PX", "400")
	}
	for _, k := range keys {
		var deadlines []int64
		for _, node := range rg.Replicas(k, 2) {
			e, found, err := bus.Get(cluster.BusAddr(node), k)
			if err != nil || !found {
				t.Fatalf("%s missing on replica %s: %v", k, node, err)
			}
			deadlines = append(deadlines, e.ExpireAt)
		}
		if deadlines[0] != deadlines[1] {
			t.Fatalf("%s replicas disagree on deadline: %v", k, deadlines)
		}
	}
	time.Sleep(600 * time.Millisecond)
	// Kill the primary of the first key: the replica must not serve it either.
	victim := rg.Owner(keys[0])
	for _, p := range procs {
		if p.addr == victim {
			p.cmd.Process.Kill()
			p.cmd.Wait()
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
