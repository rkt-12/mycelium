package server

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/store"
)

type testNode struct {
	addr string
	st   *store.Store
	srv  *Server
	c    net.Conn
	r    *bufio.Reader
}

// startCluster runs n in-process nodes sharing one ring.
func startCluster(t *testing.T, n int) ([]*testNode, *ring.Ring) {
	t.Helper()
	lns := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := range lns {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i], addrs[i] = ln, ln.Addr().String()
	}
	rg := ring.New(addrs, 64)
	nodes := make([]*testNode, n)
	for i, ln := range lns {
		peers := cluster.NewPeers(time.Second)
		st := store.New()
		srv := New(st, &Cluster{Self: addrs[i], Ring: rg, Peers: peers})
		go srv.Serve(ln)
		c, err := net.Dial("tcp", addrs[i])
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(); srv.Close(); peers.Close() })
		nodes[i] = &testNode{addrs[i], st, srv, c, bufio.NewReader(c)}
	}
	return nodes, rg
}

func (n *testNode) do(t *testing.T, args ...string) string {
	t.Helper()
	n.c.Write([]byte(cmd(args...)))
	return reply(t, n.c, n.r)
}

func TestAnyNodeServesAnyKey(t *testing.T) {
	nodes, rg := startCluster(t, 3)
	for i := 0; i < 60; i++ {
		k, v := fmt.Sprint("key", i), fmt.Sprint("val", i)
		if got := nodes[i%3].do(t, "SET", k, v, "EX", "100"); got != "+OK\r\n" {
			t.Fatalf("SET via node %d: %q", i%3, got)
		}
		want := fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		if got := nodes[(i+1)%3].do(t, "GET", k); got != want {
			t.Fatalf("GET %s via node %d: %q", k, (i+1)%3, got)
		}
		if got := nodes[(i+2)%3].do(t, "TTL", k); got != ":100\r\n" {
			t.Fatalf("TTL %s: %q", k, got)
		}
		// The value is stored only on the ring owner.
		for _, n := range nodes {
			_, _, held := n.st.Get(k)
			if held != (n.addr == rg.Owner(k)) {
				t.Fatalf("%s held=%v on %s, owner is %s", k, held, n.addr, rg.Owner(k))
			}
		}
	}
}

func TestMultiKeyAcrossNodes(t *testing.T) {
	nodes, rg := startCluster(t, 3)
	// Find keys owned by three different nodes.
	byOwner := map[string]string{}
	for i := 0; len(byOwner) < 3; i++ {
		k := fmt.Sprint("k", i)
		if _, ok := byOwner[rg.Owner(k)]; !ok {
			byOwner[rg.Owner(k)] = k
		}
	}
	var keys []string
	for _, k := range byOwner {
		keys = append(keys, k)
		nodes[0].do(t, "SET", k, "v")
	}
	if got := nodes[1].do(t, append([]string{"EXISTS", "missing"}, keys...)...); got != ":3\r\n" {
		t.Fatalf("EXISTS = %q", got)
	}
	if got := nodes[2].do(t, append([]string{"DEL"}, keys...)...); got != ":3\r\n" {
		t.Fatalf("DEL = %q", got)
	}
	if got := nodes[0].do(t, append([]string{"EXISTS"}, keys...)...); got != ":0\r\n" {
		t.Fatalf("EXISTS after DEL = %q", got)
	}
}

func TestDeadOwnerReturnsError(t *testing.T) {
	nodes, rg := startCluster(t, 2)
	nodes[1].srv.Close()
	var k string
	for i := 0; ; i++ {
		if k = fmt.Sprint("k", i); rg.Owner(k) == nodes[1].addr {
			break
		}
	}
	if got := nodes[0].do(t, "GET", k); !strings.HasPrefix(got, "-ERR owner "+nodes[1].addr+" unreachable") {
		t.Fatalf("got %q", got)
	}
}

func TestFwdRunsLocallyWithoutRerouting(t *testing.T) {
	nodes, rg := startCluster(t, 2)
	var k string
	for i := 0; ; i++ {
		if k = fmt.Sprint("k", i); rg.Owner(k) == nodes[1].addr {
			break
		}
	}
	// FWD on a non-owner must store locally, not bounce to the owner.
	nodes[0].do(t, "FWD", "SET", k, "v")
	if _, _, ok := nodes[0].st.Get(k); !ok {
		t.Fatal("FWD SET was not applied locally")
	}
	if _, _, ok := nodes[1].st.Get(k); ok {
		t.Fatal("FWD SET was rerouted")
	}
}
