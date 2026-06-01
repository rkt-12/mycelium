package server

import (
	"bufio"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/store"
)

type testNode struct {
	addr string
	st   *store.Store
	srv  *Server
	stop func() // kills the node: client server and bus
	c    net.Conn
	r    *bufio.Reader
}

// startCluster runs n in-process nodes sharing one ring, each with its own
// RESP listener and gRPC bus.
func startCluster(t *testing.T, n, replicas int) ([]*testNode, *ring.Ring) {
	t.Helper()
	listen := func() net.Listener {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	lns, busLns := make([]net.Listener, n), make([]net.Listener, n)
	addrs := make([]string, n)
	busOf := map[string]string{}
	for i := range lns {
		lns[i], busLns[i] = listen(), listen()
		addrs[i] = lns[i].Addr().String()
		busOf[addrs[i]] = busLns[i].Addr().String()
	}
	rg := ring.New(addrs, 64)
	nodes := make([]*testNode, n)
	for i := range lns {
		st := store.New()
		bus := rpc.NewClients(500 * time.Millisecond)
		srv := New(st, &Cluster{
			Self: addrs[i], Ring: rg, VNodes: 64, Replicas: replicas, Bus: bus,
			BusAddr: func(node string) string { return busOf[node] },
		})
		g := rpc.NewServer(st, nil)
		go srv.Serve(lns[i])
		go g.Serve(busLns[i])
		c, err := net.Dial("tcp", addrs[i])
		if err != nil {
			t.Fatal(err)
		}
		stop := func() { srv.Close(); g.Stop() }
		t.Cleanup(func() { c.Close(); stop(); bus.Close() })
		nodes[i] = &testNode{addrs[i], st, srv, stop, c, bufio.NewReader(c)}
	}
	return nodes, rg
}

func (n *testNode) do(t *testing.T, args ...string) string {
	t.Helper()
	n.c.Write([]byte(cmd(args...)))
	return reply(t, n.c, n.r)
}

func byAddr(nodes []*testNode, addr string) *testNode {
	for _, n := range nodes {
		if n.addr == addr {
			return n
		}
	}
	return nil
}

func TestWritesReachEveryReplica(t *testing.T) {
	nodes, rg := startCluster(t, 4, 2)
	for i := 0; i < 60; i++ {
		k, v := fmt.Sprint("key", i), fmt.Sprint("val", i)
		if got := nodes[i%4].do(t, "SET", k, v, "EX", "100"); got != "+OK\r\n" {
			t.Fatalf("SET via node %d: %q", i%4, got)
		}
		want := fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		if got := nodes[(i+1)%4].do(t, "GET", k); got != want {
			t.Fatalf("GET %s: %q", k, got)
		}
		reps := rg.Replicas(k, 2)
		var exps []int64
		for _, n := range nodes {
			e, held := n.st.Lookup(k)
			isReplica := n.addr == reps[0] || n.addr == reps[1]
			if held != isReplica {
				t.Fatalf("%s held=%v on %s, replicas are %v", k, held, n.addr, reps)
			}
			if held {
				exps = append(exps, e.ExpireAt)
			}
		}
		// Both replicas carry the same absolute deadline, so they expire together.
		if exps[0] != exps[1] || exps[0] == 0 {
			t.Fatalf("%s replicas disagree on expiry: %v", k, exps)
		}
	}
}

func TestMultiKeyAcrossNodes(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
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
	for _, k := range keys {
		for _, n := range nodes {
			if _, ok := n.st.Lookup(k); ok {
				t.Fatalf("%s still on %s after DEL", k, n.addr)
			}
		}
	}
}

// A write succeeds while one replica is down, and lands on the live one.
func TestWriteSurvivesDownReplica(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	k := "k"
	reps := rg.Replicas(k, 2)
	down, up := byAddr(nodes, reps[1]), byAddr(nodes, reps[0])
	down.stop()
	var coord *testNode
	for _, n := range nodes {
		if n != down {
			coord = n
			break
		}
	}
	if got := coord.do(t, "SET", k, "v"); got != "+OK\r\n" {
		t.Fatalf("SET with a replica down = %q", got)
	}
	if _, ok := up.st.Lookup(k); !ok {
		t.Fatal("live replica missed the write")
	}
}

// With the owner down, reads fall back to the next replica.
func TestReadFallsBackWhenPrimaryDown(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	keys := make([]string, 40)
	for i := range keys {
		keys[i] = fmt.Sprint("key", i)
		nodes[0].do(t, "SET", keys[i], "v"+keys[i])
	}
	victim := nodes[1]
	victim.stop()
	for _, coord := range []*testNode{nodes[0], nodes[2]} {
		for _, k := range keys {
			want := fmt.Sprintf("$%d\r\nv%s\r\n", len(k)+1, k)
			if got := coord.do(t, "GET", k); got != want {
				t.Fatalf("GET %s (owner %s, %s down) via %s = %q",
					k, rg.Owner(k), victim.addr, coord.addr, got)
			}
		}
	}
}

// Writes to one key racing through different coordinators leave every
// replica holding the same winner.
func TestConcurrentWritersConverge(t *testing.T) {
	nodes, rg := startCluster(t, 3, 3)
	conns := make([]*testNode, 3)
	for i, n := range nodes {
		c, err := net.Dial("tcp", n.addr)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		conns[i] = &testNode{addr: n.addr, c: c, r: bufio.NewReader(c)}
	}
	done := make(chan struct{})
	for i, c := range conns {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < 50; j++ {
				c.c.Write([]byte(cmd("SET", "hot", fmt.Sprintf("w%d-%d", i, j))))
				c.r.ReadString('\n')
			}
		}()
	}
	for range conns {
		<-done
	}
	var first store.Entry
	for i, addr := range rg.Replicas("hot", 3) {
		e, ok := byAddr(nodes, addr).st.Lookup("hot")
		if !ok {
			t.Fatalf("%s lost the key", addr)
		}
		if i == 0 {
			first = e
		} else if e.Version != first.Version || string(e.Val) != string(first.Val) {
			t.Fatalf("replicas diverged: %s=%q@%d vs %q@%d", addr, e.Val, e.Version, first.Val, first.Version)
		}
	}
}

// After a membership change drops a dead node, its keys are served by the
// survivors with no failed call to the dead node, and new writes still get
// the full replica count on live nodes.
func TestRingRebuildRoutesAroundDeadNode(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	dead := nodes[2]
	var keys []string
	for i := 0; len(keys) < 20; i++ {
		if k := fmt.Sprint("k", i); rg.Owner(k) == dead.addr {
			keys = append(keys, k)
		}
	}
	dead.stop()
	alive := []string{nodes[0].addr, nodes[1].addr}
	for _, n := range nodes[:2] {
		n.srv.SetMembers(alive)
	}
	for _, k := range keys {
		if got := nodes[0].do(t, "SET", k, "v2"); got != "+OK\r\n" {
			t.Fatalf("SET %s = %q", k, got)
		}
		for _, n := range nodes[:2] {
			if _, ok := n.st.Lookup(k); !ok {
				t.Fatalf("%s not on live node %s: replica count not restored for new writes", k, n.addr)
			}
		}
		if got := nodes[1].do(t, "GET", k); got != "$2\r\nv2\r\n" {
			t.Fatalf("GET %s = %q", k, got)
		}
	}
	// The dead node is no longer anyone's replica.
	for i := 0; i < 500; i++ {
		for _, r := range nodes[0].srv.replicas(fmt.Sprint("x", i)) {
			if r == dead.addr {
				t.Fatal("dead node still in the ring")
			}
		}
	}
}
