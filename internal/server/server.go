// Package server serves a Store to clients over RESP.
package server

import (
	"bufio"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/rkt-12/mycelium/internal/resp"
	"github.com/rkt-12/mycelium/internal/store"
)

type Server struct {
	st *store.Store

	mu    sync.Mutex
	ln    net.Listener
	conns map[net.Conn]struct{}
}

func New(st *store.Store) *Server {
	return &Server{st: st, conns: make(map[net.Conn]struct{})}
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
