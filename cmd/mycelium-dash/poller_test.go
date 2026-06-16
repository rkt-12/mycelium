package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeCluster answers CLUSTER NODES and INFO like real nodes would.
type fakeCluster struct {
	mu    sync.Mutex
	state map[string]string // addr -> state reported by the cluster
	down  map[string]bool   // not answering the dashboard
	ops   map[string]int64
}

func (f *fakeCluster) call(addr string, args ...string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[addr] {
		return nil, errors.New("refused")
	}
	switch args[0] {
	case "CLUSTER":
		var b strings.Builder
		fmt.Fprintf(&b, "*%d\r\n", len(f.state))
		for a, st := range f.state {
			line := fmt.Sprintf("%s %s 1", a, st)
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(line), line)
		}
		return []byte(b.String()), nil
	case "INFO":
		body := fmt.Sprintf("keys:10\r\nops:%d\r\nhints:0\r\n", f.ops[addr])
		return []byte(fmt.Sprintf("$%d\r\n%s\r\n", len(body), body)), nil
	}
	return nil, errors.New("unknown")
}

func newFake() *fakeCluster {
	return &fakeCluster{
		state: map[string]string{"a:1": "alive", "b:1": "alive", "c:1": "alive"},
		down:  map[string]bool{}, ops: map[string]int64{},
	}
}

func TestPollerDiscoversNodesAndRates(t *testing.T) {
	f := newFake()
	p := NewPoller([]string{"a:1"}, 16, f.call)
	t0 := time.Now()
	p.Poll(t0)
	f.ops["b:1"] = 500
	p.Poll(t0.Add(time.Second))
	s := p.State()
	if len(s.Nodes) != 3 {
		t.Fatalf("discovered %d nodes from one seed, want 3", len(s.Nodes))
	}
	for _, n := range s.Nodes {
		if n.Addr == "b:1" && n.OpsPerSec != 500 {
			t.Fatalf("b ops/s = %v, want 500", n.OpsPerSec)
		}
	}
	if len(s.Arcs) != 48 {
		t.Fatalf("arcs = %d, want 3 nodes x 16 vnodes", len(s.Arcs))
	}
}

func TestPollerLogsStateChangesAndDropsDeadFromRing(t *testing.T) {
	f := newFake()
	p := NewPoller([]string{"a:1"}, 16, f.call)
	now := time.Now()
	p.Poll(now)
	f.state["c:1"], f.down["c:1"] = "dead", true
	p.Poll(now.Add(time.Second))
	s := p.State()
	if len(s.Events) != 1 || s.Events[0].Text != "c:1: alive → dead" {
		t.Fatalf("events = %+v", s.Events)
	}
	for _, a := range s.Arcs {
		if a.Node == "c:1" {
			t.Fatal("dead node still drawn on the ring")
		}
	}
	for _, n := range s.Nodes {
		if n.Addr == "c:1" && n.Reachable {
			t.Fatal("down node shown reachable")
		}
	}
}

func TestStateEndpoint(t *testing.T) {
	f := newFake()
	p := NewPoller([]string{"a:1"}, 16, f.call)
	p.Poll(time.Now())
	rec := httptest.NewRecorder()
	handler(p).ServeHTTP(rec, httptest.NewRequest("GET", "/api/state", nil))
	var s State
	if err := json.Unmarshal(rec.Body.Bytes(), &s); err != nil || len(s.Nodes) != 3 {
		t.Fatalf("GET /api/state = %d %q, %v", rec.Code, rec.Body.String(), err)
	}
	// The page iterates these lists; null would break it.
	if strings.Contains(rec.Body.String(), "null") {
		t.Fatalf("state has a null list: %s", rec.Body.String())
	}
	rec = httptest.NewRecorder()
	handler(p).ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(rec.Body.String(), "<title>Mycelium") {
		t.Fatal("index page not served")
	}
}
