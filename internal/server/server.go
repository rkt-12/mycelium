// Package server serves the cache to clients over RESP. The node a client
// talks to coordinates the request: it reads from and writes to the nodes
// that hold the key's replicas.
package server

import (
	"bufio"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/rpc"
	"github.com/rkt-12/mycelium/internal/store"
)

// Cluster tells a node where each key's replicas live and how to reach them.
type Cluster struct {
	Self     string
	Ring     *ring.Ring
	Replicas int                      // copies of every key, including the owner's
	Bus      *rpc.Clients             // node-to-node calls
	BusAddr  func(node string) string // a node's gRPC address
}

type Server struct {
	st      *store.Store
	cl      *Cluster // nil: standalone, every key is local
	lastVer atomic.Int64

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
}

func New(st *store.Store, cl *Cluster) *Server {
	return &Server{st: st, cl: cl, conns: make(map[net.Conn]struct{})}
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

// Close stops accepting and drops every open connection.
func (s *Server) Close() error {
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
	cmd := strings.ToUpper(string(a[0]))
	switch cmd {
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

// nextVersion returns a strictly increasing write version based on wall time.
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
	return s.cl.Ring.Replicas(key, s.cl.Replicas)
}

func (s *Server) isSelf(node string) bool { return s.cl == nil || node == s.cl.Self }

// read returns key's live entry from its owner.
func (s *Server) read(key string) (store.Entry, bool, error) {
	node := s.replicas(key)[0]
	if s.isSelf(node) {
		e, ok := s.st.Lookup(key)
		return e, ok, nil
	}
	e, ok, err := s.cl.Bus.Get(s.cl.BusAddr(node), key)
	if err != nil {
		return store.Entry{}, false, errors.New("owner " + node + " unreachable")
	}
	return e, ok, nil
}

// write sends e to every replica of key in parallel. It succeeds if at
// least one replica stored it, so a single down node never fails a write.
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
				results <- result{had: s.st.Apply(key, e)}
				return
			}
			had, err := s.cl.Bus.Apply(s.cl.BusAddr(node), key, e)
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
	return hadLive, nil
}

func arity(w *bufio.Writer, a [][]byte, n int) bool {
	if len(a) != n {
		resp.WriteError(w, "wrong number of arguments for '"+strings.ToLower(string(a[0]))+"' command")
		return false
	}
	return true
}
