// Package server serves a Store to clients over RESP.
package server

import (
	"bufio"
	"bytes"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/rkt-12/mycelium/internal/cluster"
	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/ring"
	"github.com/rkt-12/mycelium/internal/store"
)

// Cluster tells a node which keys it owns and how to reach the owners of the rest.
type Cluster struct {
	Self  string
	Ring  *ring.Ring
	Peers *cluster.Peers
}

type Server struct {
	st *store.Store
	cl *Cluster // nil: standalone, serve every key locally

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
}

func New(st *store.Store, cl *Cluster) *Server {
	return &Server{st: st, cl: cl, conns: make(map[net.Conn]struct{})}
}

// fwd prefixes a command a node forwards to the key's owner. The owner runs
// it locally without re-routing, so a stale ring can never bounce a request
// between nodes forever.
const fwd = "FWD"

// keyed lists the commands routed by their first key.
var keyed = map[string]bool{"GET": true, "SET": true, "DEL": true, "EXISTS": true, "TTL": true, "PTTL": true}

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
			s.dispatch(w, args)
		}
		// Batch replies for pipelined commands; flush once the input runs dry.
		if r.Buffered() == 0 && w.Flush() != nil {
			return
		}
	}
}

// dispatch runs a command here if this node owns its key, else forwards it.
func (s *Server) dispatch(w *bufio.Writer, a [][]byte) {
	cmd := strings.ToUpper(string(a[0]))
	if cmd == fwd {
		if len(a) < 2 {
			resp.WriteError(w, "wrong number of arguments for 'fwd' command")
			return
		}
		s.local(w, a[1:])
		return
	}
	if s.cl == nil || !keyed[cmd] || len(a) < 2 {
		s.local(w, a)
		return
	}
	if (cmd == "DEL" || cmd == "EXISTS") && len(a) > 2 {
		s.multiKey(w, a)
		return
	}
	owner := s.cl.Ring.Owner(string(a[1]))
	if owner == s.cl.Self {
		s.local(w, a)
		return
	}
	reply, err := s.cl.Peers.Forward(owner, append([][]byte{[]byte(fwd)}, a...))
	if err != nil {
		resp.WriteError(w, "owner "+owner+" unreachable: "+err.Error())
		return
	}
	w.Write(reply)
}

// multiKey splits DEL/EXISTS k1 k2 ... into one routed call per key, since
// the keys may live on different nodes, and sums the counts.
func (s *Server) multiKey(w *bufio.Writer, a [][]byte) {
	var total int64
	for _, k := range a[1:] {
		var buf bytes.Buffer
		bw := bufio.NewWriter(&buf)
		s.dispatch(bw, [][]byte{a[0], k})
		bw.Flush()
		reply := buf.String()
		n, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(reply, ":"), "\r\n"), 10, 64)
		if err != nil {
			w.WriteString(reply) // pass the error through
			return
		}
		total += n
	}
	resp.WriteInt(w, total)
}

// local executes a command against this node's store.
func (s *Server) local(w *bufio.Writer, a [][]byte) {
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
		if v, _, ok := s.st.Get(string(a[1])); ok {
			resp.WriteBulk(w, v)
		} else {
			resp.WriteNull(w)
		}
	case "SET":
		s.set(w, a)
	case "DEL":
		if len(a) < 2 {
			resp.WriteError(w, "wrong number of arguments for 'del' command")
			return
		}
		var n int64
		for _, k := range a[1:] {
			if s.st.Del(string(k)) {
				n++
			}
		}
		resp.WriteInt(w, n)
	case "EXISTS":
		if len(a) < 2 {
			resp.WriteError(w, "wrong number of arguments for 'exists' command")
			return
		}
		var n int64
		for _, k := range a[1:] {
			if _, _, ok := s.st.Get(string(k)); ok {
				n++
			}
		}
		resp.WriteInt(w, n)
	case "TTL", "PTTL":
		if !arity(w, a, 2) {
			return
		}
		_, exp, ok := s.st.Get(string(a[1]))
		switch {
		case !ok:
			resp.WriteInt(w, -2)
		case exp == 0:
			resp.WriteInt(w, -1)
		case cmd == "PTTL":
			resp.WriteInt(w, exp-s.st.Now())
		default:
			resp.WriteInt(w, (exp-s.st.Now()+999)/1000) // round up like Redis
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
	s.st.Set(string(a[1]), a[2], exp)
	resp.WriteSimple(w, "OK")
}

func arity(w *bufio.Writer, a [][]byte, n int) bool {
	if len(a) != n {
		resp.WriteError(w, "wrong number of arguments for '"+strings.ToLower(string(a[0]))+"' command")
		return false
	}
	return true
}
