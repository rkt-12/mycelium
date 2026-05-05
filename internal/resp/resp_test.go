package resp

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func read(s string) ([][]byte, error) {
	return ReadCommand(bufio.NewReader(strings.NewReader(s)))
}

func join(args [][]byte) string { return string(bytes.Join(args, []byte("|"))) }

func TestReadArray(t *testing.T) {
	args, err := read("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhe\r\no\r\n")
	if err != nil || join(args) != "SET|k|he\r\no" {
		t.Fatalf("got %q, %v", join(args), err)
	}
}

func TestReadInline(t *testing.T) {
	args, err := read("GET  key\r\n")
	if err != nil || join(args) != "GET|key" {
		t.Fatalf("got %q, %v", join(args), err)
	}
}

func TestReadPipelined(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n"))
	for _, want := range []string{"PING", "GET|k"} {
		args, err := ReadCommand(r)
		if err != nil || join(args) != want {
			t.Fatalf("got %q, %v want %q", join(args), err, want)
		}
	}
	if _, err := ReadCommand(r); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

func TestReadRejectsBadInput(t *testing.T) {
	for _, in := range []string{
		"*x\r\n",
		"*99999\r\n",
		"*1\r\n:5\r\n",
		"*1\r\n$-5\r\n",
		"*1\r\n$999999999999\r\n",
		"*1\r\n$3\r\nabcXY",
	} {
		if _, err := read(in); !errors.Is(err, ErrProtocol) {
			t.Errorf("%q: want protocol error, got %v", in, err)
		}
	}
	if _, err := read("*1\r\n$10\r\nabc"); err == nil {
		t.Error("truncated bulk: want error")
	}
}

func TestWriters(t *testing.T) {
	var b bytes.Buffer
	WriteSimple(&b, "OK")
	WriteError(&b, "nope")
	WriteInt(&b, -2)
	WriteNull(&b)
	WriteBulk(&b, []byte("hi"))
	want := "+OK\r\n-ERR nope\r\n:-2\r\n$-1\r\n$2\r\nhi\r\n"
	if b.String() != want {
		t.Fatalf("got %q", b.String())
	}
}
