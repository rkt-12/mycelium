package client

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/server"
	"github.com/rkt-12/mycelium/internal/store"
)

type node struct {
	addr string
	srv  *server.Server
	kill func()
}

// startCluster runs n in-process nodes, 2 replicas, on one ring.
func startCluster(t *testing.T, n int) []*node {
	t.Helper()
	listen := func() net.Listener {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	lns, busLns := make([]net.Listener, n), make([]net.Listener, n)
	addrs, busOf := make([]string, n), map[string]string{}
	for i := range lns {
		lns[i], busLns[i] = listen(), listen()
		addrs[i] = lns[i].Addr().String()
		busOf[addrs[i]] = busLns[i].Addr().String()
	}
	rg := ring.New(addrs, ring.DefaultVNodes)
	nodes := make([]*node, n)
	for i := range lns {
		st := store.New()
		bus := rpc.NewClients(300 * time.Millisecond)
		srv := server.New(st, &server.Cluster{
			Self: addrs[i], Ring: rg, VNodes: ring.DefaultVNodes, Replicas: 2, Bus: bus,
			BusAddr: func(a string) string { return busOf[a] }, HandoffWindow: 5 * time.Second,
		})
		g := rpc.NewServer(st, nil)
		go srv.Serve(lns[i])
		go g.Serve(busLns[i])
		kill := func() { srv.Close(); g.Stop() }
		t.Cleanup(func() { kill(); bus.Close() })
		nodes[i] = &node{addrs[i], srv, kill}
	}
	return nodes
}

func newClient(t *testing.T, nodes []*node, retries int) *Client {
	t.Helper()
	c, err := New([]string{nodes[0].addr}, Options{Retries: retries, Timeout: 300 * time.Millisecond, RefreshInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestBasicOpsAndTopology(t *testing.T) {
	nodes := startCluster(t, 3)
	c := newClient(t, nodes, 1)
	if got := c.Nodes(); len(got) != 3 {
		t.Fatalf("Nodes = %v", got)
	}
	if err := c.Set("k", "v\r\nwith crlf", 0); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := c.Get("k"); err != nil || !ok || v != "v\r\nwith crlf" {
		t.Fatalf("Get = %q, %v, %v", v, ok, err)
	}
	if err := c.Set("short", "x", 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if _, ok, _ := c.Get("short"); ok {
		t.Fatal("TTL not applied")
	}
	if ok, err := c.Del("k"); err != nil || !ok {
		t.Fatalf("Del = %v, %v", ok, err)
	}
	if _, ok, _ := c.Get("k"); ok {
		t.Fatal("key present after Del")
	}
	if c.Retries() != 0 {
		t.Fatalf("healthy cluster needed %d retries", c.Retries())
	}
}

// keysOwnedBy returns n keys whose ring owner is addr.
func keysOwnedBy(nodes []*node, addr string, n int) []string {
	addrs := make([]string, len(nodes))
	for i, nd := range nodes {
		addrs[i] = nd.addr
	}
	rg := ring.New(addrs, ring.DefaultVNodes)
	var out []string
	for i := 0; len(out) < n; i++ {
		if k := fmt.Sprint("k", i); rg.Owner(k) == addr {
			out = append(out, k)
		}
	}
	return out
}

// With the owner dead and the ring not yet updated, one retry on the next
// replica makes every request succeed.
func TestOneRetrySurvivesDeadOwner(t *testing.T) {
	nodes := startCluster(t, 3)
	c := newClient(t, nodes, 1)
	keys := keysOwnedBy(nodes, nodes[1].addr, 20)
	for _, k := range keys {
		if err := c.Set(k, "v", 0); err != nil {
			t.Fatal(err)
		}
	}
	nodes[1].kill()
	for _, k := range keys {
		if v, ok, err := c.Get(k); err != nil || !ok || v != "v" {
			t.Fatalf("Get %s with owner dead = %q, %v, %v", k, v, ok, err)
		}
		if err := c.Set(k, "v2", 0); err != nil {
			t.Fatalf("Set %s with owner dead: %v", k, err)
		}
	}
	if c.Retries() == 0 {
		t.Fatal("expected retries")
	}
}

func TestNoRetryFailsOnDeadOwner(t *testing.T) {
	nodes := startCluster(t, 3)
	c := newClient(t, nodes, 0)
	k := keysOwnedBy(nodes, nodes[1].addr, 1)[0]
	nodes[1].kill()
	if _, _, err := c.Get(k); !errors.Is(err, errUnavailable) {
		t.Fatalf("Get with no retries = %v, want unavailable", err)
	}
}

func TestServerErrorsAreNotRetried(t *testing.T) {
	nodes := startCluster(t, 3)
	c := newClient(t, nodes, 1)
	_, err := c.do("k", "GET", "k", "extra")
	var se ServerError
	if !errors.As(err, &se) || c.Retries() != 0 {
		t.Fatalf("err = %v, retries = %d; want a ServerError and no retry", err, c.Retries())
	}
}

func TestRefreshFollowsMembership(t *testing.T) {
	nodes := startCluster(t, 3)
	c := newClient(t, nodes, 1)
	live := []string{nodes[0].addr, nodes[2].addr}
	for _, n := range nodes {
		n.srv.SetMembers(live)
	}
	if err := c.Refresh(); err != nil {
		t.Fatal(err)
	}
	slices.Sort(live)
	if got := c.Nodes(); !slices.Equal(got, live) {
		t.Fatalf("Nodes after refresh = %v, want %v", got, live)
	}
}

func TestParseNodesSkipsDead(t *testing.T) {
	reply := "*3\r\n$11\r\nb:2 alive 5\r\n$10\r\na:1 dead 3\r\n$13\r\nc:3 suspect 9\r\n"
	got, err := parseNodes([]byte(reply))
	if err != nil || !slices.Equal(got, []string{"b:2", "c:3"}) {
		t.Fatalf("parseNodes = %v, %v", got, err)
	}
}
