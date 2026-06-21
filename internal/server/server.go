// Package server serves the cache to clients over RESP. The node a client
// talks to coordinates the request: it reads from and writes to the nodes
// that hold the key's replicas.
package server

import (
	"bufio"
	"cmp"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rkt-12/mycelium/internal/membership"
	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/store"
)

// Cluster tells a node where each key's replicas live and how to reach them.
type Cluster struct {
	Self     string
	Ring     *ring.Ring               // initial ring; SetMembers replaces it
	VNodes   int                      // virtual nodes per member for rebuilt rings
	Replicas int                      // copies of every key, including the owner's
	Bus      *rpc.Clients             // node-to-node calls
	BusAddr  func(node string) string // a node's gRPC address
	// HandoffWindow is how long after a ring change reads that miss also ask
	// the key's replicas under the previous ring, which may still hold data
	// the new replicas have not received yet.
	HandoffWindow time.Duration
	// HintInterval is how often missed writes are replayed (0: 500ms);
	// HintLimit caps hints per node (0: DefaultHintLimit).
	HintInterval time.Duration
	HintLimit    int
	// CleanupInterval is how often keys this node does not replicate are
	// handed to their replicas and dropped (0: 5s).
	CleanupInterval time.Duration
	// Quorum switches from eventual consistency (any one replica serves) to
	// quorum reads and writes: a majority of a key's N replicas must answer
	// both, so W + R > N and every read overlaps the latest successful write.
	Quorum bool
	// Members reports the failure detector's view for CLUSTER NODES. Nil:
	// every node on the current ring is reported alive.
	Members func() []membership.Member
}

type Server struct {
	st      *store.Store
	cl      *Cluster // nil: standalone, every key is local
	ring    atomic.Pointer[ring.Ring]
	lastVer atomic.Int64

	prevRing     atomic.Pointer[ring.Ring] // ring before the last change
	handoffUntil atomic.Int64              // unix ms; reads consult prevRing until then

	hints     hints
	ops       atomic.Int64 // client commands served, for INFO
	done      chan struct{}
	closeOnce sync.Once

	rebalanceMu sync.Mutex     // one rebalance at a time
	rebalanceWG sync.WaitGroup // rebalances in flight

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
}

func New(st *store.Store, cl *Cluster) *Server {
	s := &Server{st: st, cl: cl, conns: make(map[net.Conn]struct{}), done: make(chan struct{})}
	if cl != nil {
		s.ring.Store(cl.Ring)
		// A node that (re)starts missed whatever happened while it was down,
		// when its keys lived on the ring without it. Treat that ring as the
		// previous one so reads consult those nodes until data has arrived.
		without := slices.DeleteFunc(cl.Ring.Nodes(), func(n string) bool { return n == cl.Self })
		s.prevRing.Store(ring.New(without, cl.VNodes))
		s.extendHandoff()
		s.hints.limit = cmp.Or(cl.HintLimit, DefaultHintLimit)
		go s.maintain(cmp.Or(cl.HintInterval, 500*time.Millisecond), cmp.Or(cl.CleanupInterval, 5*time.Second))
	}
	return s
}

// Serve accepts connections until the listener is closed.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	for {
		c, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		go s.handle(c)
	}
}

// Close stops accepting, drops every open connection and stops hint replay.
func (s *Server) Close() error {
	s.closeOnce.Do(func() { close(s.done) })
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		c.Close()
	}
	if s.ln != nil {
		return s.ln.Close()
	}
	return nil
}

func (s *Server) handle(c net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		c.Close()
	}()
	r, w := bufio.NewReader(c), bufio.NewWriter(c)
	for {
		args, err := resp.ReadCommand(r)
		if err != nil {
			if errors.Is(err, resp.ErrProtocol) {
				resp.WriteError(w, err.Error())
				w.Flush()
			}
			return
		}
		if len(args) > 0 {
			s.exec(w, args)
		}
		// Batch replies for pipelined commands; flush once the input runs dry.
		if r.Buffered() == 0 && w.Flush() != nil {
			return
		}
	}
}

func (s *Server) exec(w *bufio.Writer, a [][]byte) {
	s.ops.Add(1)
	cmd := strings.ToUpper(string(a[0]))
	switch cmd {
	case "INFO":
		resp.WriteBulk(w, fmt.Appendf(nil, "keys:%d\r\nops:%d\r\nhints:%d\r\nused_bytes:%d\r\nevictions:%d\r\n",
			s.st.Len(), s.ops.Load(), s.hints.count(), s.st.UsedBytes(), s.st.Evictions()))
	case "PING":
		if len(a) == 2 {
			resp.WriteBulk(w, a[1])
		} else {
			resp.WriteSimple(w, "PONG")
		}
	case "GET":
		if !arity(w, a, 2) {
			return
		}
		e, ok, err := s.read(string(a[1]))
		switch {
		case err != nil:
			resp.WriteError(w, err.Error())
		case ok:
			resp.WriteBulk(w, e.Val)
		default:
			resp.WriteNull(w)
		}
	case "SET":
		s.set(w, a)
	case "DEL", "EXISTS":
		if len(a) < 2 {
			resp.WriteError(w, "wrong number of arguments for '"+strings.ToLower(cmd)+"' command")
			return
		}
		var n int64
		for _, k := range a[1:] {
			var hit bool
			var err error
			if cmd == "DEL" {
				hit, err = s.write(string(k), store.Entry{Deleted: true, Version: s.nextVersion()})
			} else {
				_, hit, err = s.read(string(k))
			}
			if err != nil {
				resp.WriteError(w, err.Error())
				return
			}
			if hit {
				n++
			}
		}
		resp.WriteInt(w, n)
	case "TTL", "PTTL":
		if !arity(w, a, 2) {
			return
		}
		e, ok, err := s.read(string(a[1]))
		switch {
		case err != nil:
			resp.WriteError(w, err.Error())
		case !ok:
			resp.WriteInt(w, -2)
		case e.ExpireAt == 0:
			resp.WriteInt(w, -1)
		case cmd == "PTTL":
			resp.WriteInt(w, e.ExpireAt-s.st.Now())
		default:
			resp.WriteInt(w, (e.ExpireAt-s.st.Now()+999)/1000) // round up like Redis
		}
	case "COMMAND":
		// redis-cli sends COMMAND DOCS on connect; an empty reply keeps it happy.
		w.WriteString("*0\r\n")
	case "CLUSTER":
		if len(a) != 2 || strings.ToUpper(string(a[1])) != "NODES" {
			resp.WriteError(w, "only CLUSTER NODES is supported")
			return
		}
		if s.cl == nil {
			resp.WriteError(w, "this instance has cluster support disabled")
			return
		}
		lines := s.clusterNodes()
		w.WriteString("*" + strconv.Itoa(len(lines)) + "\r\n")
		for _, l := range lines {
			resp.WriteBulk(w, []byte(l))
		}
	default:
		resp.WriteError(w, "unknown command '"+string(a[0])+"'")
	}
}

// set handles SET key value [EX seconds | PX milliseconds].
func (s *Server) set(w *bufio.Writer, a [][]byte) {
	if len(a) != 3 && len(a) != 5 {
		resp.WriteError(w, "wrong number of arguments for 'set' command")
		return
	}
	var exp int64
	if len(a) == 5 {
		n, err := strconv.ParseInt(string(a[4]), 10, 64)
		if err != nil || n <= 0 {
			resp.WriteError(w, "invalid expire time in 'set' command")
			return
		}
		switch strings.ToUpper(string(a[3])) {
		case "EX":
			if n > (1<<62)/1000 {
				resp.WriteError(w, "invalid expire time in 'set' command")
				return
			}
			exp = s.st.Now() + n*1000
		case "PX":
			exp = s.st.Now() + n
		default:
			resp.WriteError(w, "syntax error")
			return
		}
	}
	// The deadline is fixed here, once, so every replica expires the key together.
	if _, err := s.write(string(a[1]), store.Entry{Val: a[2], ExpireAt: exp, Version: s.nextVersion()}); err != nil {
		resp.WriteError(w, err.Error())
		return
	}
	resp.WriteSimple(w, "OK")
}

// nextVersion returns a strictly increasing write version based on wall
// time. Replicas keep the highest version, so concurrent writes through
// different nodes resolve to the same winner everywhere (last write wins).
// shortcut: wall clocks across nodes can skew, so "last" is approximate;
// upgrade to hybrid logical clocks if writes to one key race across nodes.
func (s *Server) nextVersion() int64 {
	for {
		last, now := s.lastVer.Load(), time.Now().UnixNano()
		if now <= last {
			now = last + 1
		}
		if s.lastVer.CompareAndSwap(last, now) {
			return now
		}
	}
}

// replicas returns the nodes holding key, owner first. "" means this node
// when running standalone.
func (s *Server) replicas(key string) []string {
	if s.cl == nil {
		return []string{""}
	}
	return s.ring.Load().Replicas(key, s.cl.Replicas)
}

func (s *Server) isSelf(node string) bool { return s.cl == nil || node == s.cl.Self }

// answer is one replica's reply to a read.
type answer struct {
	node  string
	e     store.Entry
	found bool
	err   error
}

func (s *Server) fetch(node, key string) answer {
	if s.isSelf(node) {
		e, found := s.st.Raw(key)
		return answer{node: node, e: e, found: found}
	}
	e, found, err := s.cl.Bus.Get(s.cl.BusAddr(node), key)
	return answer{node, e, found, err}
}

// read returns key's live entry.
//
// Fast path: the owner has it. Otherwise every other replica is asked in
// parallel, plus, during a handoff after a ring change, the replicas under
// the previous ring, so a key not yet streamed to its new owner is still
// served. The highest version wins, and current replicas that answered with
// less are repaired in the background.
func (s *Server) read(key string) (store.Entry, bool, error) {
	reps := s.replicas(key)
	prev := s.prevRing.Load()
	inHandoff := prev != nil && s.cl != nil && s.st.Now() < s.handoffUntil.Load()
	first := s.fetch(reps[0], key)
	// During a handoff, nodes briefly disagree on the ring and the owner may
	// hold an older copy, so the owner alone is not trusted then.
	if !inHandoff && !s.quorumMode() && first.err == nil && first.found && first.e.Live(s.st.Now()) {
		return first.e, true, nil
	}

	ask := slices.Clone(reps[1:])
	if inHandoff {
		for _, n := range prev.Replicas(key, s.cl.Replicas) {
			if !slices.Contains(reps, n) && !slices.Contains(ask, n) {
				ask = append(ask, n)
			}
		}
	}
	answers := make(chan answer, len(ask))
	for _, n := range ask {
		go func() { answers <- s.fetch(n, key) }()
	}
	all := []answer{first}
	for range ask {
		all = append(all, <-answers)
	}

	var best *answer
	var errs []string
	for i := range all {
		a := &all[i]
		if a.err != nil {
			errs = append(errs, a.node+": "+a.err.Error())
		} else if a.found && (best == nil || store.Newer(a.e, best.e)) {
			best = a
		}
	}
	if len(errs) == len(all) {
		return store.Entry{}, false, fmt.Errorf("no replica of the key is reachable (%v)", errs)
	}
	if s.quorumMode() {
		answered := 0
		for _, a := range all {
			if a.err == nil && slices.Contains(reps, a.node) {
				answered++
			}
		}
		if need := s.quorumSize(); answered < need {
			return store.Entry{}, false, fmt.Errorf("read quorum not reached: %d of %d replicas answered, need %d", answered, s.cl.Replicas, need)
		}
	}
	if best == nil {
		return store.Entry{}, false, nil
	}
	s.repair(key, best.e, reps, all)
	if !best.e.Live(s.st.Now()) {
		return store.Entry{}, false, nil
	}
	return best.e, true, nil
}

// repair writes e to current replicas that answered with nothing or an
// older version. Unreachable replicas are left to hinted handoff.
func (s *Server) repair(key string, e store.Entry, reps []string, answers []answer) {
	for _, a := range answers {
		if a.err != nil || !slices.Contains(reps, a.node) || (a.found && !store.Newer(e, a.e)) {
			continue
		}
		go func() {
			if s.isSelf(a.node) {
				s.st.Apply(key, e)
			} else {
				s.cl.Bus.Apply(s.cl.BusAddr(a.node), key, e)
			}
		}()
	}
}

// write sends e to every replica of key in parallel. In eventual mode it
// succeeds if at least one replica stored it, so a single down node never
// fails a write; in quorum mode a majority must. Replicas that missed it
// get a hint.
func (s *Server) write(key string, e store.Entry) (hadLive bool, err error) {
	nodes := s.replicas(key)
	type result struct {
		had bool
		err error
	}
	results := make(chan result, len(nodes))
	for _, node := range nodes {
		go func() {
			if s.isSelf(node) {
				_, had := s.st.Apply(key, e)
				results <- result{had: had}
				return
			}
			had, err := s.cl.Bus.Apply(s.cl.BusAddr(node), key, e)
			if err != nil {
				s.hints.add(node, key, e) // replayed when the node answers again
			}
			results <- result{had, err}
		}()
	}
	ok := 0
	for range nodes {
		r := <-results
		if r.err == nil {
			ok++
			hadLive = hadLive || r.had
		}
	}
	if ok == 0 {
		return false, errors.New("no replica of the key is reachable")
	}
	if s.quorumMode() && ok < s.quorumSize() {
		// Not rolled back: replicas that stored it keep it (as in Dynamo).
		return false, fmt.Errorf("write quorum not reached: %d of %d replicas acknowledged, need %d", ok, s.cl.Replicas, s.quorumSize())
	}
	return hadLive, nil
}

func arity(w *bufio.Writer, a [][]byte, n int) bool {
	if len(a) != n {
		resp.WriteError(w, "wrong number of arguments for '"+strings.ToLower(string(a[0]))+"' command")
		return false
	}
	return true
}

// clusterNodes describes each known node as "addr state incarnation", the
// topology smart clients route by.
func (s *Server) clusterNodes() []string {
	if s.cl.Members == nil {
		var out []string
		for _, n := range s.ring.Load().Nodes() {
			out = append(out, n+" alive 0")
		}
		return out
	}
	var out []string
	for _, m := range s.cl.Members() {
		out = append(out, fmt.Sprintf("%s %s %d", m.Addr, m.State, m.Incarnation))
	}
	return out
}

func (s *Server) quorumMode() bool { return s.cl != nil && s.cl.Quorum }

// quorum is the majority of n replicas.
func quorum(n int) int { return n/2 + 1 }

// quorumSize is a majority of the configured replica count, not of the
// replicas currently on the ring: otherwise the quorum would shrink as nodes
// die and a lone survivor would accept writes on its own.
func (s *Server) quorumSize() int { return quorum(s.cl.Replicas) }
