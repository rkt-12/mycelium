package main

import (
	"bufio"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/rkt-12/mycelium/client"
	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/ring"
)

// NodeView is one node as the dashboard shows it.
type NodeView struct {
	Addr      string  `json:"addr"`
	State     string  `json:"state"`     // cluster's view: alive, suspect, dead
	Reachable bool    `json:"reachable"` // answered the dashboard's INFO
	Keys      int64   `json:"keys"`
	OpsPerSec float64 `json:"opsPerSec"`
	Hints     int64   `json:"hints"`
}

type Event struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

type State struct {
	Updated time.Time  `json:"updated"`
	Nodes   []NodeView `json:"nodes"`
	Arcs    []ring.Arc `json:"arcs"` // ring of the non-dead nodes
	Events  []Event    `json:"events"`
}

// caller sends one command to one node and returns the raw reply.
type caller func(addr string, args ...string) ([]byte, error)

// Poller builds the cluster picture from CLUSTER NODES and per-node INFO.
type Poller struct {
	call   caller
	vnodes int

	mu      sync.Mutex
	known   []string
	state   State
	lastOps map[string]int64
	lastAt  time.Time
}

const maxEvents = 50

func NewPoller(seeds []string, vnodes int, call caller) *Poller {
	// Empty, not nil, slices: they encode as [] rather than null for the page.
	return &Poller{call: call, vnodes: vnodes, known: slices.Clone(seeds), lastOps: map[string]int64{},
		state: State{Nodes: []NodeView{}, Arcs: []ring.Arc{}, Events: []Event{}}}
}

func (p *Poller) State() State {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.state
	s.Nodes, s.Arcs, s.Events = slices.Clone(s.Nodes), slices.Clone(s.Arcs), slices.Clone(s.Events)
	return s
}

// Poll refreshes the state once.
func (p *Poller) Poll(now time.Time) {
	p.mu.Lock()
	known := slices.Clone(p.known)
	p.mu.Unlock()

	// Membership as the cluster sees it, from the first node that answers.
	view := map[string]string{}
	for _, a := range known {
		reply, err := p.call(a, "CLUSTER", "NODES")
		if err != nil {
			continue
		}
		infos, err := client.ParseClusterNodes(reply)
		if err != nil {
			continue
		}
		for _, ni := range infos {
			view[ni.Addr] = ni.State
			if !slices.Contains(known, ni.Addr) {
				known = append(known, ni.Addr)
			}
		}
		break
	}
	slices.Sort(known)

	type info struct {
		ok               bool
		keys, ops, hints int64
	}
	infos := make([]info, len(known))
	var wg sync.WaitGroup
	for i, a := range known {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if reply, err := p.call(a, "INFO"); err == nil {
				f := parseInfo(reply)
				infos[i] = info{true, f["keys"], f["ops"], f["hints"]}
			}
		}()
	}
	wg.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()
	dt := now.Sub(p.lastAt).Seconds()
	prev := map[string]NodeView{}
	for _, n := range p.state.Nodes {
		prev[n.Addr] = n
	}
	nodes := []NodeView{}
	var live []string
	for i, a := range known {
		st := view[a]
		if st == "" {
			st = "unknown"
		}
		n := NodeView{Addr: a, State: st, Reachable: infos[i].ok, Keys: infos[i].keys, Hints: infos[i].hints}
		if infos[i].ok {
			if last, ok := p.lastOps[a]; ok && dt > 0 && infos[i].ops >= last {
				n.OpsPerSec = float64(infos[i].ops-last) / dt
			}
			p.lastOps[a] = infos[i].ops
		} else {
			delete(p.lastOps, a) // a restarted node's counter starts over
		}
		if old, seen := prev[a]; seen && old.State != n.State {
			p.addEvent(now, fmt.Sprintf("%s: %s → %s", a, old.State, n.State))
		} else if !seen && len(p.state.Nodes) > 0 {
			p.addEvent(now, fmt.Sprintf("%s joined as %s", a, n.State))
		}
		if st != "dead" && st != "unknown" {
			live = append(live, a)
		}
		nodes = append(nodes, n)
	}
	p.known = known
	p.lastAt = now
	p.state.Updated, p.state.Nodes = now, nodes
	p.state.Arcs = ring.New(live, p.vnodes).Arcs()
}

func (p *Poller) addEvent(at time.Time, text string) {
	p.state.Events = append(p.state.Events, Event{at, text})
	if len(p.state.Events) > maxEvents {
		p.state.Events = p.state.Events[len(p.state.Events)-maxEvents:]
	}
}

// parseInfo reads the "name:value" lines of an INFO bulk reply.
func parseInfo(reply []byte) map[string]int64 {
	out := map[string]int64{}
	for _, line := range strings.Split(string(reply), "\r\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			if n, err := strconv.ParseInt(v, 10, 64); err == nil {
				out[k] = n
			}
		}
	}
	return out
}

// dialCall is the real caller: a short-lived connection per command, so a
// dead node costs one timeout and leaves nothing behind.
func dialCall(timeout time.Duration) caller {
	return func(addr string, args ...string) ([]byte, error) {
		c, err := net.DialTimeout("tcp", addr, timeout)
		if err != nil {
			return nil, err
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(timeout))
		b := make([][]byte, len(args))
		for i, a := range args {
			b[i] = []byte(a)
		}
		if err := resp.WriteCommand(c, b); err != nil {
			return nil, err
		}
		reply, err := resp.ReadReply(bufio.NewReader(c))
		if err == nil && len(reply) > 0 && reply[0] == '-' {
			return nil, fmt.Errorf("%s", strings.TrimSpace(string(reply[1:])))
		}
		return reply, err
	}
}
