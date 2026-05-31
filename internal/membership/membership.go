// Package membership is a SWIM failure detector with gossip dissemination.
//
// Each protocol period a node pings one peer (round-robin over a shuffled
// list, so every peer is probed within N periods). If the peer does not
// answer, the node asks K others to ping it indirectly. If nobody reaches it,
// it becomes suspect; a suspect that does not refute within SuspectTimeout is
// dead. Every ping and reply carries the sender's view of the membership, so
// state spreads epidemically.
//
// Incarnation numbers order conflicting claims about a node. Only the node
// itself raises its incarnation, to refute a suspicion. A node starts at its
// boot time in ms, so a restarted node outranks the dead entry it left behind.
package membership

import (
	"math/rand/v2"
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
	Addr        string
	State       State
	Incarnation uint64
}

// Transport carries probes between nodes. Addresses are node ids.
type Transport interface {
	Ping(addr string, gossip []Member) (reply []Member, err error)
	PingReq(via, target string, gossip []Member) (ack bool, reply []Member, err error)
}

type Config struct {
	Interval       time.Duration // protocol period: one probe per period
	IndirectProbes int           // K helpers asked when a direct ping fails
	SuspectTimeout time.Duration // how long a suspect has to refute
}

type List struct {
	self string
	t    Transport
	cfg  Config

	mu          sync.Mutex
	inc         uint64 // own incarnation
	members     map[string]*Member
	suspectedAt map[string]time.Time
	order       []string // probe order for the current round
	next        int

	notifyMu     sync.Mutex
	onChange     func(alive []string)
	lastNotified []string

	stop     chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// New starts with every seed assumed alive at incarnation 0, so the seeds'
// own gossip (with real incarnations) overrides these placeholders.
func New(self string, seeds []string, t Transport, cfg Config) *List {
	if cfg.IndirectProbes <= 0 {
		cfg.IndirectProbes = 2
	}
	l := &List{
		self: self, t: t, cfg: cfg,
		inc:         uint64(time.Now().UnixMilli()),
		members:     map[string]*Member{},
		suspectedAt: map[string]time.Time{},
		stop:        make(chan struct{}),
	}
	for _, s := range seeds {
		if s != self {
			l.members[s] = &Member{Addr: s}
		}
	}
	l.lastNotified = l.Alive()
	return l
}

// OnChange registers fn to receive the set of non-dead members (self
// included, sorted) whenever it changes. Calls are serialized and always
// carry the latest state.
func (l *List) OnChange(fn func(alive []string)) {
	l.notifyMu.Lock()
	l.onChange = fn
	l.notifyMu.Unlock()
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
				if target, ok := l.nextTarget(); ok {
					l.probe(target)
				}
				l.expireSuspects()
			case <-l.stop:
				return
			}
		}
	}()
}

func (l *List) Stop() {
	l.stopOnce.Do(func() { close(l.stop) })
	l.wg.Wait()
}

// nextTarget walks a shuffled list of live peers, reshuffling each round.
func (l *List) nextTarget() (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		if l.next >= len(l.order) {
			l.order = l.order[:0]
			for a, m := range l.members {
				if m.State != Dead {
					l.order = append(l.order, a)
				}
			}
			if len(l.order) == 0 {
				return "", false
			}
			rand.Shuffle(len(l.order), func(i, j int) { l.order[i], l.order[j] = l.order[j], l.order[i] })
			l.next = 0
		}
		a := l.order[l.next]
		l.next++
		if m := l.members[a]; m != nil && m.State != Dead {
			return a, true
		}
	}
}

func (l *List) probe(target string) {
	if reply, err := l.t.Ping(target, l.Gossip()); err == nil {
		l.Merge(reply)
		return
	}
	helpers := l.helpers(target)
	acks := make(chan bool, len(helpers))
	for _, h := range helpers {
		go func() {
			ack, reply, err := l.t.PingReq(h, target, l.Gossip())
			if err == nil {
				l.Merge(reply)
			}
			acks <- err == nil && ack
		}()
	}
	for range helpers {
		if <-acks {
			return
		}
	}
	l.suspect(target)
}

// helpers picks up to K random live peers other than target.
func (l *List) helpers(target string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for a, m := range l.members {
		if a != target && m.State == Alive {
			out = append(out, a)
		}
	}
	rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out[:min(len(out), l.cfg.IndirectProbes)]
}

func (l *List) suspect(addr string) {
	l.mu.Lock()
	m := l.members[addr]
	if m == nil || m.State != Alive {
		l.mu.Unlock()
		return
	}
	m.State = Suspect
	l.suspectedAt[addr] = time.Now()
	l.mu.Unlock()
	l.notify()
}

func (l *List) expireSuspects() {
	changed := false
	l.mu.Lock()
	for a, at := range l.suspectedAt {
		m := l.members[a]
		if m.State != Suspect {
			delete(l.suspectedAt, a)
		} else if time.Since(at) > l.cfg.SuspectTimeout {
			m.State = Dead
			delete(l.suspectedAt, a)
			changed = true
		}
	}
	l.mu.Unlock()
	if changed {
		l.notify()
	}
}

// Merge applies gossip from another node.
func (l *List) Merge(gossip []Member) {
	changed := false
	l.mu.Lock()
	for _, g := range gossip {
		if g.Addr == l.self {
			// Someone thinks we are suspect or dead: refute by outranking them.
			if g.State != Alive && g.Incarnation >= l.inc {
				l.inc = g.Incarnation + 1
			}
			continue
		}
		cur, known := l.members[g.Addr]
		if known && !overrides(g, *cur) {
			continue
		}
		if !known {
			cur = &Member{Addr: g.Addr}
			l.members[g.Addr] = cur
		}
		if g.State == Suspect && cur.State != Suspect {
			l.suspectedAt[g.Addr] = time.Now() // our own timer for refutation
		}
		changed = changed || !known || cur.State != g.State
		*cur = g
	}
	l.mu.Unlock()
	if changed {
		l.notify()
	}
}

// overrides reports whether claim g about a node supersedes what we hold.
// Higher incarnations win; at equal incarnation dead > suspect > alive.
func overrides(g, cur Member) bool {
	if g.Incarnation != cur.Incarnation {
		return g.Incarnation > cur.Incarnation
	}
	return g.State > cur.State
}

// Gossip returns this node's view of the cluster, itself included.
func (l *List) Gossip() []Member {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Member, 0, len(l.members)+1)
	out = append(out, Member{Addr: l.self, State: Alive, Incarnation: l.inc})
	for _, m := range l.members {
		out = append(out, *m)
	}
	return out
}

// HandlePing answers a probe: merge the sender's gossip, reply with ours.
func (l *List) HandlePing(gossip []Member) []Member {
	l.Merge(gossip)
	return l.Gossip()
}

// HandlePingReq probes target on another node's behalf.
func (l *List) HandlePingReq(target string, gossip []Member) (bool, []Member) {
	l.Merge(gossip)
	reply, err := l.t.Ping(target, l.Gossip())
	if err == nil {
		l.Merge(reply)
	}
	return err == nil, l.Gossip()
}

// Alive returns the members not known to be dead, self included, sorted.
// Suspects count: they may be fine, and dropping them early causes churn.
func (l *List) Alive() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []string{l.self}
	for a, m := range l.members {
		if m.State != Dead {
			out = append(out, a)
		}
	}
	slices.Sort(out)
	return out
}

// Members returns a snapshot of every known member, self included.
func (l *List) Members() []Member {
	out := l.Gossip()
	slices.SortFunc(out, func(a, b Member) int { return strings.Compare(a.Addr, b.Addr) })
	return out
}

// notify delivers the current alive set if it differs from the last one
// delivered. Serialized, and it reads state after taking notifyMu, so the
// last call always reflects the latest membership.
func (l *List) notify() {
	l.notifyMu.Lock()
	defer l.notifyMu.Unlock()
	alive := l.Alive()
	if slices.Equal(alive, l.lastNotified) {
		return
	}
	l.lastNotified = alive
	if l.onChange != nil {
		l.onChange(alive)
	}
}
