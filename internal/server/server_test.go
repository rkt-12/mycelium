package server

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rkt-12/mycelium/internal/store"
)

func start(t *testing.T) (net.Conn, *bufio.Reader) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := New(store.New(), nil)
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c, bufio.NewReader(c)
}

// cmd encodes args as a RESP array, the way real clients send them.
func cmd(args ...string) string {
	var b strings.Builder
	b.WriteString("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		b.WriteString("$" + strconv.Itoa(len(a)) + "\r\n" + a + "\r\n")
	}
	return b.String()
}

// reply reads one full reply, including the payload line of a bulk string.
func reply(t *testing.T, c net.Conn, r *bufio.Reader) string {
	t.Helper()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	if strings.HasPrefix(line, "$") && line != "$-1\r\n" {
		body, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		line += body
	}
	return line
}

func TestCommands(t *testing.T) {
	c, r := start(t)
	steps := []struct{ in, want string }{
		{cmd("PING"), "+PONG\r\n"},
		{cmd("PING", "hi"), "$2\r\nhi\r\n"},
		{cmd("GET", "k"), "$-1\r\n"},
		{cmd("SET", "k", "v"), "+OK\r\n"},
		{cmd("GET", "k"), "$1\r\nv\r\n"},
		{cmd("TTL", "k"), ":-1\r\n"},
		{cmd("SET", "k", "v2", "EX", "10"), "+OK\r\n"},
		{cmd("TTL", "k"), ":10\r\n"},
		{cmd("EXISTS", "k", "nope"), ":1\r\n"},
		{cmd("DEL", "k", "nope"), ":1\r\n"},
		{cmd("TTL", "k"), ":-2\r\n"},
		{cmd("SET", "k"), "-ERR wrong number of arguments for 'set' command\r\n"},
		{cmd("SET", "k", "v", "EX", "0"), "-ERR invalid expire time in 'set' command\r\n"},
		{cmd("SET", "k", "v", "XX", "5"), "-ERR syntax error\r\n"},
		{cmd("FLY"), "-ERR unknown command 'FLY'\r\n"},
		{"get k\r\n", "$-1\r\n"}, // inline
	}
	for _, s := range steps {
		c.Write([]byte(s.in))
		if got := reply(t, c, r); got != s.want {
			t.Fatalf("%q: got %q want %q", s.in, got, s.want)
		}
	}
}

func TestPXExpires(t *testing.T) {
	c, r := start(t)
	c.Write([]byte(cmd("SET", "k", "v", "PX", "30")))
	reply(t, c, r)
	time.Sleep(60 * time.Millisecond)
	c.Write([]byte(cmd("GET", "k")))
	if got := reply(t, c, r); got != "$-1\r\n" {
		t.Fatalf("key alive after PX deadline: %q", got)
	}
}

func TestPipelining(t *testing.T) {
	c, r := start(t)
	c.Write([]byte(cmd("SET", "a", "1") + cmd("SET", "b", "2") + cmd("GET", "a") + cmd("GET", "b")))
	for _, want := range []string{"+OK\r\n", "+OK\r\n", "$1\r\n1\r\n", "$1\r\n2\r\n"} {
		if got := reply(t, c, r); got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}

func TestProtocolErrorClosesConn(t *testing.T) {
	c, r := start(t)
	c.Write([]byte("*1\r\n:oops\r\n"))
	if got := reply(t, c, r); !strings.HasPrefix(got, "-ERR protocol error") {
		t.Fatalf("got %q", got)
	}
	if _, err := r.ReadByte(); err == nil {
		t.Fatal("connection still open after protocol error")
	}
}
