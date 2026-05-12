package cluster

import (
	"bufio"
	"net"
	"sync"
	"time"

	"github.com/rkt-12/mycelium/internal/resp"
)

const maxIdlePerPeer = 32

type peerConn struct {
	net.Conn
	r *bufio.Reader
}

// Peers forwards commands to other nodes over pooled RESP connections.
type Peers struct {
	Timeout time.Duration

	mu     sync.Mutex
	idle   map[string][]*peerConn
	closed bool
}

func NewPeers(timeout time.Duration) *Peers {
	return &Peers{Timeout: timeout, idle: make(map[string][]*peerConn)}
}

// Forward sends args to addr and returns the raw reply.
func (p *Peers) Forward(addr string, args [][]byte) ([]byte, error) {
	c, err := p.get(addr)
	if err != nil {
		return nil, err
	}
	c.SetDeadline(time.Now().Add(p.Timeout))
	if err := resp.WriteCommand(c, args); err != nil {
		c.Close()
		return nil, err
	}
	reply, err := resp.ReadReply(c.r)
	if err != nil {
		c.Close() // the stream may be half-read; never reuse it
		return nil, err
	}
	p.put(addr, c)
	return reply, nil
}

func (p *Peers) get(addr string) (*peerConn, error) {
	p.mu.Lock()
	if l := p.idle[addr]; len(l) > 0 {
		c := l[len(l)-1]
		p.idle[addr] = l[:len(l)-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	nc, err := net.DialTimeout("tcp", addr, p.Timeout)
	if err != nil {
		return nil, err
	}
	return &peerConn{nc, bufio.NewReader(nc)}, nil
}

func (p *Peers) put(addr string, c *peerConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || len(p.idle[addr]) >= maxIdlePerPeer {
		c.Close()
		return
	}
	p.idle[addr] = append(p.idle[addr], c)
}

// Close drops all idle connections.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, l := range p.idle {
		for _, c := range l {
			c.Close()
		}
	}
	p.idle = nil
}
