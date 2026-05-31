package membership

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeNet connects Lists in memory. Nodes can be killed and single
// directed links cut.
type fakeNet struct {
	mu    sync.Mutex
	nodes map[string]*List
	dead  map[string]bool
	cut   map[[2]string]bool // from -> to
}

func newNet() *fakeNet {
	return &fakeNet{nodes: map[string]*List{}, dead: map[string]bool{}, cut: map[[2]string]bool{}}
}

func (n *fakeNet) reach(from, to string) (*List, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.dead[from] || n.dead[to] || n.cut[[2]string{from, to}] || n.nodes[to] == nil {
		return nil, errors.New("unreachable")
	}
	return n.nodes[to], nil
}

// transport is one node's view of the network.
type transport struct {
	net  *fakeNet
	from string
}

func (t transport) Ping(addr string, g []Member) ([]Member, error) {
	l, err := t.net.reach(t.from, addr)
	if err != nil {
		return nil, err
	}
	return l.HandlePing(g), nil
}

func (t transport) PingReq(via, target string, g []Member) (bool, []Member, error) {
	l, err := t.net.reach(t.from, via)
	if err != nil {
		return false, nil, err
	}
	ack, reply := l.HandlePingReq(target, g)
	return ack, reply, nil
}

var fast = Config{Interval: 5 * time.Millisecond, IndirectProbes: 2, SuspectTimeout: 60 * time.Millisecond}

func (n *fakeNet) start(t *testing.T, addr string, seeds []string) *List {
	t.Helper()
	l := New(addr, seeds, transport{n, addr}, fast)
	n.mu.Lock()
	n.nodes[addr] = l
	n.dead[addr] = false
	n.mu.Unlock()
	l.Start()
	t.Cleanup(l.Stop)
	return l
}

func cluster(t *testing.T, size int) (*fakeNet, []*List, []string) {
	t.Helper()
	n := newNet()
	addrs := make([]string, size)
	for i := range addrs {
		addrs[i] = fmt.Sprintf("n%d", i)
	}
	lists := make([]*List, size)
	for i, a := range addrs {
		lists[i] = n.start(t, a, addrs)
	}
	return n, lists, addrs
}

func stateOf(l *List, addr string) (State, uint64) {
	for _, m := range l.Members() {
		if m.Addr == addr {
			return m.State, m.Incarnation
		}
	}
	return -1, 0
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestKilledNodeDeclaredDeadEverywhere(t *testing.T) {
	net, lists, addrs := cluster(t, 5)
	start := time.Now()
	net.mu.Lock()
	net.dead["n3"] = true
	net.mu.Unlock()
	for i, l := range lists {
		if i == 3 {
			continue
		}
		waitFor(t, fmt.Sprintf("n%d to see n3 dead", i), func() bool {
			s, _ := stateOf(l, "n3")
			return s == Dead
		})
	}
	t.Logf("n3 dead on all 4 survivors after %v", time.Since(start).Round(time.Millisecond))
	want := slices.DeleteFunc(slices.Clone(addrs), func(a string) bool { return a == "n3" })
	if got := lists[0].Alive(); !slices.Equal(got, want) {
		t.Fatalf("Alive = %v, want %v", got, want)
	}
}

// A broken link between two nodes must not get either declared dead:
// indirect probes through other nodes still reach it.
func TestIndirectProbeSavesNodeBehindBrokenLink(t *testing.T) {
	net, lists, _ := cluster(t, 4)
	net.mu.Lock()
	net.cut[[2]string{"n0", "n1"}] = true
	net.mu.Unlock()
	time.Sleep(300 * time.Millisecond) // many probe rounds, several suspect timeouts
	for _, l := range lists {
		for _, m := range l.Members() {
			if m.State == Dead {
				t.Fatalf("%s declared dead by %s despite indirect path", m.Addr, l.self)
			}
		}
	}
}

// A node wrongly suspected refutes it by raising its incarnation.
func TestSuspicionIsRefuted(t *testing.T) {
	_, lists, _ := cluster(t, 3)
	_, inc := stateOf(lists[1], "n1")
	lists[0].Merge([]Member{{Addr: "n1", State: Suspect, Incarnation: inc}})
	waitFor(t, "n1 to refute", func() bool {
		s, newInc := stateOf(lists[0], "n1")
		return s == Alive && newInc > inc
	})
}

// A killed node that restarts gets a higher incarnation from its boot time
// and is accepted back by everyone.
func TestRestartedNodeRejoins(t *testing.T) {
	net, lists, addrs := cluster(t, 4)
	net.mu.Lock()
	net.dead["n2"] = true
	net.mu.Unlock()
	waitFor(t, "n2 dead", func() bool { s, _ := stateOf(lists[0], "n2"); return s == Dead })

	lists[2].Stop()
	time.Sleep(2 * time.Millisecond) // boot time must differ from the old one
	net.start(t, "n2", addrs)
	for i, l := range lists {
		if i == 2 {
			continue
		}
		waitFor(t, fmt.Sprintf("n%d to see n2 alive", i), func() bool { s, _ := stateOf(l, "n2"); return s == Alive })
	}
}

// A node that only knows one seed is learned by the whole cluster via gossip.
func TestJoinSpreadsByGossip(t *testing.T) {
	net, lists, _ := cluster(t, 4)
	net.start(t, "new", []string{"n0"})
	for i, l := range lists {
		waitFor(t, fmt.Sprintf("n%d to learn of new", i), func() bool { s, _ := stateOf(l, "new"); return s == Alive })
	}
}

func TestOverrides(t *testing.T) {
	m := func(s State, inc uint64) Member { return Member{Addr: "x", State: s, Incarnation: inc} }
	cases := []struct {
		g, cur Member
		want   bool
	}{
		{m(Suspect, 1), m(Alive, 1), true},
		{m(Alive, 1), m(Suspect, 1), false}, // only the node itself refutes, with a higher inc
		{m(Alive, 2), m(Suspect, 1), true},
		{m(Dead, 1), m(Suspect, 1), true},
		{m(Alive, 1), m(Dead, 1), false},
		{m(Alive, 2), m(Dead, 1), true}, // restart
		{m(Dead, 1), m(Alive, 2), false},
	}
	for _, c := range cases {
		if got := overrides(c.g, c.cur); got != c.want {
			t.Errorf("overrides(%v@%d, %v@%d) = %v", c.g.State, c.g.Incarnation, c.cur.State, c.cur.Incarnation, got)
		}
	}
}

func TestOnChangeSerializedAndLatest(t *testing.T) {
	net, lists, _ := cluster(t, 3)
	var mu sync.Mutex
	var last []string
	lists[0].OnChange(func(alive []string) { mu.Lock(); last = alive; mu.Unlock() })
	net.mu.Lock()
	net.dead["n2"] = true
	net.mu.Unlock()
	waitFor(t, "notification", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Equal(last, []string{"n0", "n1"})
	})
}
