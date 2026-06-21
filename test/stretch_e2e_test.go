package test

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	smart "github.com/rkt-12/mycelium/client"
	"github.com/rkt-12/mycelium/internal/loadgen"
	"github.com/rkt-12/mycelium/internal/resp"
)

// info returns a node's INFO fields.
func info(t *testing.T, addr string) map[string]int64 {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(2 * time.Second))
	resp.WriteCommand(c, [][]byte{[]byte("INFO")})
	reply, err := resp.ReadReply(bufio.NewReader(c))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int64{}
	for _, line := range strings.Split(string(reply), "\r\n") {
		if k, v, ok := strings.Cut(line, ":"); ok {
			out[k], _ = strconv.ParseInt(v, 10, 64)
		}
	}
	return out
}

// Writing ~5x more data than fits keeps every node under its cap, and a
// hot set read throughout survives the eviction churn.
func TestEvictionKeepsNodesUnderCap(t *testing.T) {
	procs, _ := startReplicated(t, 3, 2, "-max-memory-mb", "1", "-eviction", "lru")
	c, err := smart.New(addrsOf(procs), smart.Options{Retries: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	val := strings.Repeat("x", 200)
	hot := make([]string, 50)
	for i := range hot {
		hot[i] = fmt.Sprint("hot", i)
		c.Set(hot[i], val, 0)
	}
	const cold = 8000 // ~8000 x 2 copies x ~270 B = ~4.3 MB against 3 MB total
	for i := 0; i < cold; i++ {
		if err := c.Set(fmt.Sprint("cold", i), val, 0); err != nil {
			t.Fatalf("SET cold%d: %v", i, err)
		}
		if i%40 == 0 {
			for _, k := range hot { // keep the hot set recently used
				c.Get(k)
			}
		}
	}

	const limit = 1 << 20
	var evictions int64
	for _, p := range procs {
		in := info(t, p.addr)
		t.Logf("%s: %d keys, %d KB used, %d evictions", p.addr, in["keys"], in["used_bytes"]>>10, in["evictions"])
		if in["used_bytes"] > limit {
			t.Fatalf("%s uses %d bytes, over its %d cap", p.addr, in["used_bytes"], limit)
		}
		evictions += in["evictions"]
	}
	if evictions == 0 {
		t.Fatal("no evictions: the test wrote too little to prove anything")
	}
	kept := 0
	for _, k := range hot {
		if _, ok, _ := c.Get(k); ok {
			kept++
		}
	}
	t.Logf("hot set: %d/%d keys survived %d evictions", kept, len(hot), evictions)
	if kept < len(hot)*8/10 {
		t.Fatalf("only %d of %d hot keys survived", kept, len(hot))
	}
}

// Quorum mode with N=3: verified traffic sees no failures and no stale
// reads while one node is killed, and refuses writes once a majority is gone.
func TestQuorumModeUnderChaos(t *testing.T) {
	if testing.Short() {
		t.Skip("runs real processes for ~10s")
	}
	procs, _ := startReplicated(t, 3, 3, "-consistency", "quorum")
	c, err := smart.New(addrsOf(procs), smart.Options{Retries: 1, RefreshInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	done := make(chan loadgen.Summary)
	go func() {
		sum, err := loadgen.Run(c, loadgen.Config{
			Workers: 8, Keys: 800, ReadRatio: 0.7,
			Duration: 6 * time.Second, Report: time.Second, Out: logWriter{t},
		})
		if err != nil {
			t.Error(err)
		}
		done <- sum
	}()
	time.Sleep(2500 * time.Millisecond)
	t.Logf(">>> SIGKILL %s (2 of 3 replicas remain: still a majority)", procs[2].addr)
	procs[2].kill()
	sum := <-done
	t.Log(sum)
	if sum.Errors > 0 || sum.Stale > 0 {
		t.Fatalf("quorum mode with a majority up: %d errors, %d stale reads; first error: %s",
			sum.Errors, sum.Stale, sum.FirstError)
	}

	t.Logf(">>> SIGKILL %s (1 of 3 left: no majority)", procs[1].addr)
	procs[1].kill()
	got := procs[0].cl.do(t, "SET", "after", "v")
	if !strings.HasPrefix(got, "-ERR write quorum not reached") {
		t.Fatalf("SET without a majority = %q, want a quorum error", got)
	}
	t.Logf("without a majority, writes are refused: %s", got)

	// Still refused once the failure detector has dropped the dead nodes
	// from the ring: the quorum is 2 of the configured 3, however few
	// nodes remain.
	time.Sleep(1500 * time.Millisecond)
	if got := procs[0].cl.do(t, "SET", "after", "v"); !strings.HasPrefix(got, "-ERR write quorum not reached") {
		t.Fatalf("SET on a lone survivor after detection = %q, want a quorum error", got)
	}
}
