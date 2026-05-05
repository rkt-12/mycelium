// Package resp implements the subset of RESP2 (the Redis wire protocol)
// a cache server needs, so stock clients like redis-cli can talk to it.
package resp

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Limits that stop a malicious client from making us allocate unbounded memory.
const (
	MaxArgs = 1024
	MaxBulk = 512 << 20
	maxLine = 64 << 10
)

var ErrProtocol = errors.New("protocol error")

// ReadCommand reads one command: an array of bulk strings, or an inline
// space-separated line (what telnet sends).
func ReadCommand(r *bufio.Reader) ([][]byte, error) {
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		fields := strings.Fields(line)
		args := make([][]byte, len(fields))
		for i, f := range fields {
			args[i] = []byte(f)
		}
		return args, nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 || n > MaxArgs {
		return nil, fmt.Errorf("%w: bad array length %q", ErrProtocol, line)
	}
	args := make([][]byte, n)
	for i := range args {
		h, err := readLine(r)
		if err != nil {
			return nil, err
		}
		if !strings.HasPrefix(h, "$") {
			return nil, fmt.Errorf("%w: expected bulk string, got %q", ErrProtocol, h)
		}
		l, err := strconv.Atoi(h[1:])
		if err != nil || l < 0 || l > MaxBulk {
			return nil, fmt.Errorf("%w: bad bulk length %q", ErrProtocol, h)
		}
		buf := make([]byte, l+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		if buf[l] != '\r' || buf[l+1] != '\n' {
			return nil, fmt.Errorf("%w: bulk string not CRLF terminated", ErrProtocol)
		}
		args[i] = buf[:l]
	}
	return args, nil
}

func readLine(r *bufio.Reader) (string, error) {
	var sb strings.Builder
	for {
		chunk, isPrefix, err := r.ReadLine()
		if err != nil {
			return "", err
		}
		sb.Write(chunk)
		if sb.Len() > maxLine {
			return "", fmt.Errorf("%w: line too long", ErrProtocol)
		}
		if !isPrefix {
			return strings.TrimSuffix(sb.String(), "\r"), nil
		}
	}
}

// Writers for each RESP2 reply type.

func WriteSimple(w io.Writer, s string) { fmt.Fprintf(w, "+%s\r\n", s) }
func WriteError(w io.Writer, s string)  { fmt.Fprintf(w, "-ERR %s\r\n", s) }
func WriteInt(w io.Writer, n int64)     { fmt.Fprintf(w, ":%d\r\n", n) }
func WriteNull(w io.Writer)             { io.WriteString(w, "$-1\r\n") }
func WriteBulk(w io.Writer, b []byte) {
	fmt.Fprintf(w, "$%d\r\n", len(b))
	w.Write(b)
	io.WriteString(w, "\r\n")
}
