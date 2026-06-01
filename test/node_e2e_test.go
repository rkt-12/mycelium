// Package test holds end-to-end tests that run real node processes.
package test

import (
	"bufio"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// buildNode compiles the node binary once per test run.
func buildNode(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "mycelium-node")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	out, err := exec.Command("go", "build", "-o", bin, "../cmd/mycelium-node").CombinedOutput()
	if err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

var (
	portsMu   sync.Mutex
	usedPorts = map[int]bool{}
)

// freeAddr picks a client port whose bus port (+10000) is also free.
// OS-assigned ephemeral ports are too high to leave room for the bus. Every
// port handed out (client and bus) is reserved for the whole test run, so one
// node's client port can never be another node's bus port.
func freeAddr(t *testing.T) string {
	t.Helper()
	portsMu.Lock()
	defer portsMu.Unlock()
	for i := 0; i < 100; i++ {
		port := 20000 + rand.IntN(25000)
		if usedPorts[port] || usedPorts[port+10000] {
			continue
		}
		a, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
		if err != nil {
			continue
		}
		b, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port+10000))
		a.Close()
		if err != nil {
			continue
		}
		b.Close()
		usedPorts[port], usedPorts[port+10000] = true, true
		return fmt.Sprintf("127.0.0.1:%d", port)
	}
	t.Fatal("no free port pair")
	return ""
}

// startNode launches a node process and waits until it accepts connections.
func startNode(t *testing.T, bin, addr string, extra ...string) *exec.Cmd {
	t.Helper()
	cmd := exec.Command(bin, append([]string{"-addr", addr, "-sweep", "20ms"}, extra...)...)
	if os.Getenv("NODE_LOGS") != "" {
		cmd.Stderr = os.Stderr
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.Dial("tcp", addr)
		if err == nil {
			c.Close()
			return cmd
		}
		if time.Now().After(deadline) {
			t.Fatalf("node never came up on %s: %v", addr, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// client is a minimal RESP client: enough to drive the node like redis-cli does.
type client struct {
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return &client{c, bufio.NewReader(c)}
}

func (cl *client) do(t *testing.T, args ...string) string {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	cl.c.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := cl.c.Write([]byte(b.String())); err != nil {
		t.Fatal(err)
	}
	line, err := cl.r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	line = strings.TrimSuffix(line, "\r\n")
	if strings.HasPrefix(line, "$") && line != "$-1" {
		body, err := cl.r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSuffix(body, "\r\n")
	}
	return line
}

func TestNodeEndToEnd(t *testing.T) {
	bin := buildNode(t)
	addr := freeAddr(t)
	startNode(t, bin, addr)
	a, b := dial(t, addr), dial(t, addr)

	if got := a.do(t, "PING"); got != "+PONG" {
		t.Fatalf("PING = %q", got)
	}
	// A write on one connection is visible on another.
	a.do(t, "SET", "user:1", "alice")
	if got := b.do(t, "GET", "user:1"); got != "alice" {
		t.Fatalf("GET = %q", got)
	}
	// TTL is honored by the running node, including by the background sweeper.
	a.do(t, "SET", "session", "x", "PX", "100")
	if got := b.do(t, "EXISTS", "session"); got != ":1" {
		t.Fatalf("EXISTS before expiry = %q", got)
	}
	time.Sleep(200 * time.Millisecond)
	if got := b.do(t, "GET", "session"); got != "$-1" {
		t.Fatalf("GET after expiry = %q", got)
	}
	if got := a.do(t, "DEL", "user:1"); got != ":1" {
		t.Fatalf("DEL = %q", got)
	}
}

func TestNodeManyClients(t *testing.T) {
	bin := buildNode(t)
	addr := freeAddr(t)
	startNode(t, bin, addr)

	const clients, ops = 20, 200
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		go func(i int) {
			c, err := net.Dial("tcp", addr)
			if err != nil {
				errs <- err
				return
			}
			defer c.Close()
			r := bufio.NewReader(c)
			for j := 0; j < ops; j++ {
				k, v := fmt.Sprintf("k%d-%d", i, j), fmt.Sprint(j)
				fmt.Fprintf(c, "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(k), k, len(v), v)
				if l, _ := r.ReadString('\n'); l != "+OK\r\n" {
					errs <- fmt.Errorf("SET %s: %q", k, l)
					return
				}
				fmt.Fprintf(c, "*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n", len(k), k)
				r.ReadString('\n')
				if l, _ := r.ReadString('\n'); l != v+"\r\n" {
					errs <- fmt.Errorf("GET %s: %q", k, l)
					return
				}
			}
			errs <- nil
		}(i)
	}
	for i := 0; i < clients; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}
