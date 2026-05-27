// Package membership tracks which cluster nodes are alive.
package membership

import (
	"slices"
	"strings"
	"sync"
	"time"
)

type State int8

const (
	Alive State = iota
	Suspect
	Dead
)

func (s State) String() string {
	return [...]string{"alive", "suspect", "dead"}[s]
}

// Member is one node as seen by this node.
type Member struct {
	Addr  string
	State State
}

// Transport probes another node. Addresses are node ids (client addresses).
type Transport interface {
	Ping(addr string) error
}

type Config struct {
	Interval time.Duration // how often every peer is probed
	Timeout  time.Duration // silence after which a peer is declared dead
}

// List is a heartbeat failure detector: every Interval it pings every peer,
// and a peer silent for Timeout is dead.
type List struct {
	self string
	t    Transport
	cfg  Config

	mu       sync.Mutex
	members  map[string]*Member
	lastAck  map[string]time.Time
	onChange func(alive []string)

	stop chan struct{}
	wg   sync.WaitGroup
}

// New starts with every seed assumed alive.
func New(self string, seeds []string, t Transport, cfg Config) *List {
	l := &List{
		self: self, t: t, cfg: cfg,
		members: map[string]*Member{self: {Addr: self}},
		lastAck: map[string]time.Time{},
		stop:    make(chan struct{}),
	}
	now := time.Now()
	for _, s := range seeds {
		if s != self {
			l.members[s] = &Member{Addr: s}
			l.lastAck[s] = now
		}
	}
	return l
}

// OnChange registers fn to receive the alive set whenever it changes.
func (l *List) OnChange(fn func(alive []string)) {
	l.mu.Lock()
	l.onChange = fn
	l.mu.Unlock()
}

func (l *List) Start() {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		t := time.NewTicker(l.cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				l.probeAll()
			case <-l.stop:
				return
			}
		}
	}()
}

func (l *List) Stop() {
	close(l.stop)
	l.wg.Wait()
}

func (l *List) probeAll() {
	var wg sync.WaitGroup
	for _, addr := range l.peers() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := l.t.Ping(addr)
			l.record(addr, err == nil)
		}()
	}
	wg.Wait()
}

func (l *List) record(addr string, ok bool) {
	l.mu.Lock()
	m := l.members[addr]
	prev := m.State
	if ok {
		l.lastAck[addr] = time.Now()
		m.State = Alive
	} else if time.Since(l.lastAck[addr]) > l.cfg.Timeout {
		m.State = Dead
	}
	changed, fn, alive := m.State != prev, l.onChange, l.aliveLocked()
	l.mu.Unlock()
	if changed && fn != nil {
		fn(alive)
	}
}

func (l *List) peers() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for a := range l.members {
		if a != l.self {
			out = append(out, a)
		}
	}
	return out
}

// Alive returns the members not known to be dead, sorted.
func (l *List) Alive() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.aliveLocked()
}

func (l *List) aliveLocked() []string {
	var out []string
	for a, m := range l.members {
		if m.State != Dead {
			out = append(out, a)
		}
	}
	slices.Sort(out)
	return out
}

// Members returns a snapshot of every known member.
func (l *List) Members() []Member {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Member, 0, len(l.members))
	for _, m := range l.members {
		out = append(out, *m)
	}
	slices.SortFunc(out, func(a, b Member) int { return strings.Compare(a.Addr, b.Addr) })
	return out
}
