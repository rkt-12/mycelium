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

// WriteCommand encodes args as a RESP array, the form clients send commands in.
func WriteCommand(w io.Writer, args [][]byte) error {
	b := make([]byte, 0, 64)
	b = fmt.Appendf(b, "*%d\r\n", len(args))
	for _, a := range args {
		b = fmt.Appendf(b, "$%d\r\n", len(a))
		b = append(b, a...)
		b = append(b, "\r\n"...)
	}
	_, err := w.Write(b)
	return err
}

// ReadReply reads one complete reply and returns its raw bytes, so a node
// can relay a peer's answer to its own client unchanged.
func ReadReply(r *bufio.Reader) ([]byte, error) {
	return readReply(r, nil, 0)
}

func readReply(r *bufio.Reader, out []byte, depth int) ([]byte, error) {
	if depth > 8 {
		return nil, fmt.Errorf("%w: reply nested too deep", ErrProtocol)
	}
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, fmt.Errorf("%w: empty reply line", ErrProtocol)
	}
	out = append(append(out, line...), "\r\n"...)
	switch line[0] {
	case '+', '-', ':':
		return out, nil
	case '$':
		n, err := strconv.Atoi(line[1:])
		if err != nil || n < -1 || n > MaxBulk {
			return nil, fmt.Errorf("%w: bad bulk length %q", ErrProtocol, line)
		}
		if n == -1 {
			return out, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return append(out, buf...), nil
	case '*':
		n, err := strconv.Atoi(line[1:])
		if err != nil || n < -1 || n > MaxArgs {
			return nil, fmt.Errorf("%w: bad array length %q", ErrProtocol, line)
		}
		for i := 0; i < n; i++ {
			if out, err = readReply(r, out, depth+1); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	return nil, fmt.Errorf("%w: unknown reply type %q", ErrProtocol, line)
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
