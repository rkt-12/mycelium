package cluster

import (
	"bufio"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/resp"
)

// echoServer replies to every command with its first argument as a bulk
// string and counts accepted connections.
func echoServer(t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	var accepted atomic.Int32
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					args, err := resp.ReadCommand(r)
					if err != nil {
						return
					}
					resp.WriteBulk(c, args[0])
				}
			}()
		}
	}()
	return ln.Addr().String(), &accepted
}

func TestForwardReusesConnections(t *testing.T) {
	addr, accepted := echoServer(t)
	p := NewPeers(time.Second)
	defer p.Close()
	for i := 0; i < 5; i++ {
		got, err := p.Forward(addr, [][]byte{[]byte("hello")})
		if err != nil || string(got) != "$5\r\nhello\r\n" {
			t.Fatalf("Forward = %q, %v", got, err)
		}
	}
	if n := accepted.Load(); n != 1 {
		t.Fatalf("opened %d connections for sequential calls, want 1", n)
	}
}

func TestForwardToDeadPeerFails(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	p := NewPeers(200 * time.Millisecond)
	defer p.Close()
	if _, err := p.Forward(addr, [][]byte{[]byte("x")}); err == nil {
		t.Fatal("Forward to closed port succeeded")
	}
}

func TestForwardTimesOutOnSilentPeer(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			defer c.Close()
			time.Sleep(2 * time.Second) // accept, never reply
		}
	}()
	p := NewPeers(100 * time.Millisecond)
	defer p.Close()
	start := time.Now()
	if _, err := p.Forward(ln.Addr().String(), [][]byte{[]byte("x")}); err == nil {
		t.Fatal("Forward to silent peer succeeded")
	}
	if time.Since(start) > time.Second {
		t.Fatal("timeout not enforced")
	}
}
