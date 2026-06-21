package server

import (
	"bufio"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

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

	busAddr string
	busMu   sync.Mutex
	bus     *grpc.Server
}

// stopBus makes the node unreachable to its peers without any ring change,
// like a short network blip.
func (n *testNode) stopBus() {
	n.busMu.Lock()
	defer n.busMu.Unlock()
	n.bus.Stop()
}

func (n *testNode) startBus(t *testing.T) {
	t.Helper()
	ln, err := net.Listen("tcp", n.busAddr)
	if err != nil {
		t.Fatal(err)
	}
	n.busMu.Lock()
	defer n.busMu.Unlock()
	n.bus = rpc.NewServer(n.st, nil)
	go n.bus.Serve(ln)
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
			Self: addrs[i], Ring: rg, VNodes: 64, Replicas: replicas, Bus: bus, HandoffWindow: 5 * time.Second,
			HintInterval: 20 * time.Millisecond,
			BusAddr:      func(node string) string { return busOf[node] },
		})
		g := rpc.NewServer(st, nil)
		go srv.Serve(lns[i])
		go g.Serve(busLns[i])
		c, err := net.Dial("tcp", addrs[i])
		if err != nil {
			t.Fatal(err)
		}
		nd := &testNode{addr: addrs[i], st: st, srv: srv, c: c, r: bufio.NewReader(c), busAddr: busOf[addrs[i]], bus: g}
		nd.stop = func() { srv.Close(); nd.stopBus() }
		t.Cleanup(func() { c.Close(); nd.stop(); bus.Close() })
		nodes[i] = nd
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

// holders returns the nodes whose store holds a live k.
func holders(nodes []*testNode, k string) []string {
	var out []string
	for _, n := range nodes {
		if _, ok := n.st.Lookup(k); ok {
			out = append(out, n.addr)
		}
	}
	slices.Sort(out)
	return out
}

func setMembers(nodes []*testNode, members []string) {
	for _, n := range nodes {
		n.srv.SetMembers(members)
	}
	for _, n := range nodes {
		n.srv.WaitRebalanced()
	}
}

// A node joining the ring receives exactly the keys it now replicates, and
// nodes that stopped replicating a key hand it off.
func TestJoinStreamsKeysToNewNode(t *testing.T) {
	nodes, _ := startCluster(t, 3, 2)
	two := []string{nodes[0].addr, nodes[1].addr}
	setMembers(nodes, two)
	const n = 300
	for i := 0; i < n; i++ {
		nodes[i%2].do(t, "SET", fmt.Sprint("k", i), "v")
	}
	all := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
	setMembers(nodes, all)

	full := ring.New(all, 64)
	gained := 0
	for i := 0; i < n; i++ {
		k := fmt.Sprint("k", i)
		want := full.Replicas(k, 2)
		slices.Sort(want)
		if got := holders(nodes, k); !slices.Equal(got, want) {
			t.Fatalf("%s held by %v, want exactly its replicas %v", k, got, want)
		}
		if slices.Contains(want, nodes[2].addr) {
			gained++
		}
	}
	t.Logf("joining node received %d of %d keys", gained, n)
	if gained == 0 {
		t.Fatal("joining node received nothing")
	}
}

// When a node dies, survivors push its keys to their new replicas so every
// key is back to full replication.
func TestDeathRestoresReplicaCount(t *testing.T) {
	nodes, _ := startCluster(t, 4, 2)
	const n = 300
	for i := 0; i < n; i++ {
		nodes[i%4].do(t, "SET", fmt.Sprint("k", i), "v")
	}
	nodes[3].stop()
	live := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
	setMembers(nodes[:3], live)
	survivors := ring.New(live, 64)
	for i := 0; i < n; i++ {
		k := fmt.Sprint("k", i)
		want := survivors.Replicas(k, 2)
		slices.Sort(want)
		if got := holders(nodes[:3], k); !slices.Equal(got, want) {
			t.Fatalf("%s held by %v, want %v", k, got, want)
		}
	}
}

// Tombstones are handed off too, so a delete is not undone by a rebalance.
func TestRebalanceCarriesDeletes(t *testing.T) {
	nodes, _ := startCluster(t, 3, 2)
	setMembers(nodes, []string{nodes[0].addr, nodes[1].addr})
	nodes[0].do(t, "SET", "k", "v")
	nodes[0].do(t, "DEL", "k")
	setMembers(nodes, []string{nodes[0].addr, nodes[1].addr, nodes[2].addr})
	for _, nd := range nodes {
		if got := nd.do(t, "GET", "k"); got != "$-1\r\n" {
			t.Fatalf("deleted key came back via %s: %q", nd.addr, got)
		}
	}
}

// Mid-handoff (ring changed, no data streamed yet), every key is still
// readable through every node, and read repair fills in the new replicas.
func TestReadsServedFromOldOwnersDuringHandoff(t *testing.T) {
	nodes, _ := startCluster(t, 3, 2)
	setMembers(nodes, []string{nodes[0].addr, nodes[1].addr})
	const n = 200
	for i := 0; i < n; i++ {
		nodes[0].do(t, "SET", fmt.Sprint("k", i), fmt.Sprint("v", i))
	}
	all := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
	full := ring.New(all, 64)
	for _, nd := range nodes {
		nd.srv.setRing(full) // swap rings without rebalancing
	}
	if nodes[2].st.Len() != 0 {
		t.Fatal("new node should start empty")
	}
	for i := 0; i < n; i++ {
		k, v := fmt.Sprint("k", i), fmt.Sprint("v", i)
		want := fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
		for _, nd := range nodes {
			if got := nd.do(t, "GET", k); got != want {
				t.Fatalf("GET %s via %s mid-handoff = %q", k, nd.addr, got)
			}
		}
	}
	// Keys the new node owns miss on the fast path, so the read repairs
	// them onto it in the background. (Keys it is second replica for are
	// served by the owner and arrive through rebalancing instead.)
	deadline := time.Now().Add(2 * time.Second)
	for {
		missing := 0
		for i := 0; i < n; i++ {
			k := fmt.Sprint("k", i)
			if full.Owner(k) == nodes[2].addr {
				if _, ok := nodes[2].st.Lookup(k); !ok {
					missing++
				}
			}
		}
		if missing == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("read repair left %d owned keys missing on the new node", missing)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Without the handoff window, the same situation loses reads: this is what
// the window protects against.
func TestWithoutHandoffWindowReadsMiss(t *testing.T) {
	nodes, _ := startCluster(t, 3, 2)
	setMembers(nodes, []string{nodes[0].addr, nodes[1].addr})
	all := []string{nodes[0].addr, nodes[1].addr, nodes[2].addr}
	full := ring.New(all, 64)
	var k string
	for i := 0; ; i++ {
		// a key whose new replicas are the new node plus a node that never had it
		k = fmt.Sprint("k", i)
		was, now := ring.New(all[:2], 64).Replicas(k, 2), full.Replicas(k, 2)
		if now[0] == nodes[2].addr && !slices.Contains(was, now[1]) {
			break
		}
		if i > 10000 {
			t.Skip("no key with fully disjoint replica sets on this ring")
		}
	}
	nodes[0].do(t, "SET", k, "v")
	for _, nd := range nodes {
		nd.srv.cl.HandoffWindow = 0
		nd.srv.setRing(full)
	}
	if got := nodes[0].do(t, "GET", k); got != "$-1\r\n" {
		t.Fatalf("expected a miss without the handoff window, got %q", got)
	}
}

// A replica that misses writes during a blip too short to change the ring
// receives them from hints once it is reachable again.
func TestHintedHandoffDeliversMissedWrites(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	blip := nodes[2]
	var keys []string
	for i := 0; len(keys) < 30; i++ {
		if k := fmt.Sprint("k", i); slices.Contains(rg.Replicas(k, 2), blip.addr) {
			keys = append(keys, k)
		}
	}
	blip.stopBus()
	for _, k := range keys {
		if got := nodes[0].do(t, "SET", k, "missed"); got != "+OK\r\n" {
			t.Fatalf("SET %s during blip = %q", k, got)
		}
	}
	if blip.st.Len() != 0 {
		t.Fatal("unreachable node received writes")
	}
	pending := 0
	for _, n := range nodes {
		pending += n.srv.hints.count()
	}
	if pending < len(keys) {
		t.Fatalf("%d hints pending, want at least %d", pending, len(keys))
	}

	blip.startBus(t)
	waitFor(t, "hints delivered", func() bool {
		for _, k := range keys {
			if e, ok := blip.st.Lookup(k); !ok || string(e.Val) != "missed" {
				return false
			}
		}
		return true
	})
	waitFor(t, "hints cleared", func() bool {
		for _, n := range nodes {
			if n.srv.hints.count() != 0 {
				return false
			}
		}
		return true
	})
}

func TestHintsCappedAndKeepNewest(t *testing.T) {
	h := hints{limit: 2}
	h.add("n", "a", store.Entry{Val: []byte("1"), Version: 1})
	h.add("n", "a", store.Entry{Val: []byte("2"), Version: 2})
	h.add("n", "a", store.Entry{Val: []byte("old"), Version: 1})
	h.add("n", "b", store.Entry{Version: 1})
	h.add("n", "c", store.Entry{Version: 1}) // over the cap
	if h.count() != 2 || h.dropped != 1 {
		t.Fatalf("count=%d dropped=%d, want 2 and 1", h.count(), h.dropped)
	}
	if string(h.pending["n"]["a"].Val) != "2" {
		t.Fatal("hint did not keep the newest write")
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A key left on a node that does not replicate it (a late write from a
// node with a stale ring) is moved to its replicas by the cleanup pass.
func TestCleanupMovesOrphans(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	var k string
	var orphanHost *testNode
	for i := 0; orphanHost == nil; i++ {
		k = fmt.Sprint("k", i)
		for _, n := range nodes {
			if !slices.Contains(rg.Replicas(k, 2), n.addr) {
				orphanHost = n
			}
		}
	}
	orphanHost.st.Apply(k, store.Entry{Val: []byte("late"), Version: 7})
	r := orphanHost.srv.ring.Load()
	orphanHost.srv.rebalance(r, r) // what the periodic cleanup runs
	if _, ok := orphanHost.st.Raw(k); ok {
		t.Fatal("orphan not dropped")
	}
	for _, addr := range rg.Replicas(k, 2) {
		if e, ok := byAddr(nodes, addr).st.Lookup(k); !ok || string(e.Val) != "late" {
			t.Fatalf("replica %s missing the orphaned write", addr)
		}
	}
}

// During a handoff the owner's copy is not trusted alone: a newer copy on
// another replica wins.
func TestHandoffReadPrefersNewestCopy(t *testing.T) {
	nodes, rg := startCluster(t, 3, 2)
	for _, n := range nodes {
		n.srv.setRing(rg) // opens the handoff window without moving data
	}
	k := "k"
	reps := rg.Replicas(k, 2)
	byAddr(nodes, reps[0]).st.Apply(k, store.Entry{Val: []byte("old"), Version: 1})
	byAddr(nodes, reps[1]).st.Apply(k, store.Entry{Val: []byte("new"), Version: 2})
	if got := nodes[0].do(t, "GET", k); got != "$3\r\nnew\r\n" {
		t.Fatalf("GET during handoff = %q, want the newest copy", got)
	}
}

func setQuorum(nodes []*testNode, on bool) {
	for _, n := range nodes {
		n.srv.cl.Quorum = on
	}
}

// With N=3 a majority is 2: one replica down is fine, two are not.
func TestQuorumToleratesMinorityFailure(t *testing.T) {
	nodes, _ := startCluster(t, 3, 3)
	setQuorum(nodes, true)
	nodes[0].do(t, "SET", "k", "v1")

	nodes[2].stop()
	if got := nodes[0].do(t, "SET", "k", "v2"); got != "+OK\r\n" {
		t.Fatalf("quorum SET with 1 of 3 down = %q", got)
	}
	if got := nodes[1].do(t, "GET", "k"); got != "$2\r\nv2\r\n" {
		t.Fatalf("quorum GET with 1 of 3 down = %q", got)
	}

	nodes[1].stop()
	if got := nodes[0].do(t, "SET", "k", "v3"); !strings.HasPrefix(got, "-ERR write quorum not reached: 1 of 3") {
		t.Fatalf("quorum SET with 2 of 3 down = %q, want a quorum error", got)
	}
	if got := nodes[0].do(t, "GET", "k"); !strings.HasPrefix(got, "-ERR read quorum not reached") {
		t.Fatalf("quorum GET with 2 of 3 down = %q, want a quorum error", got)
	}

	// Eventual mode makes the opposite trade: it stays available.
	setQuorum(nodes[:1], false)
	if got := nodes[0].do(t, "SET", "k", "v4"); got != "+OK\r\n" {
		t.Fatalf("eventual SET with 2 of 3 down = %q", got)
	}
}

// When the owner holds a stale copy, eventual mode's fast path returns it;
// quorum mode reads a majority and returns the newest.
func TestQuorumReadReturnsNewestDespiteStaleOwner(t *testing.T) {
	nodes, rg := startCluster(t, 3, 3)
	reps := rg.Replicas("k", 3)
	byAddr(nodes, reps[0]).st.Apply("k", store.Entry{Val: []byte("old"), Version: 1})
	byAddr(nodes, reps[1]).st.Apply("k", store.Entry{Val: []byte("new"), Version: 2})
	byAddr(nodes, reps[2]).st.Apply("k", store.Entry{Val: []byte("new"), Version: 2})
	// Outside any handoff window, as in steady state.
	for _, n := range nodes {
		n.srv.handoffUntil.Store(0)
	}

	if got := nodes[0].do(t, "GET", "k"); got != "$3\r\nold\r\n" {
		t.Fatalf("eventual GET = %q, expected the owner's stale copy", got)
	}
	setQuorum(nodes, true)
	if got := nodes[0].do(t, "GET", "k"); got != "$3\r\nnew\r\n" {
		t.Fatalf("quorum GET = %q, want the newest copy", got)
	}
	// The quorum read repaired the stale owner.
	waitFor(t, "owner repaired", func() bool {
		e, _ := byAddr(nodes, reps[0]).st.Lookup("k")
		return string(e.Val) == "new"
	})
}

func TestQuorumSizes(t *testing.T) {
	for n, want := range map[int]int{1: 1, 2: 2, 3: 2, 4: 3, 5: 3} {
		if got := quorum(n); got != want {
			t.Errorf("quorum(%d) = %d, want %d", n, got, want)
		}
	}
}

// The quorum does not shrink with the ring: a lone survivor of a 3-replica
// cluster refuses writes even after the others leave its ring.
func TestQuorumDoesNotShrinkWithRing(t *testing.T) {
	nodes, _ := startCluster(t, 3, 3)
	setQuorum(nodes, true)
	nodes[1].stop()
	nodes[2].stop()
	nodes[0].srv.SetMembers([]string{nodes[0].addr})
	if got := nodes[0].do(t, "SET", "k", "v"); !strings.HasPrefix(got, "-ERR write quorum not reached: 1 of 3") {
		t.Fatalf("lone survivor SET = %q, want a quorum error", got)
	}
}
