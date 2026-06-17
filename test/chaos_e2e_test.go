package test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	smart "github.com/rkt-12/mycelium/client"
	"github.com/rkt-12/mycelium/internal/loadgen"
	"github.com/rkt-12/mycelium/internal/rpc"
)

type logWriter struct{ t *testing.T }

func (w logWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// The project's acceptance test: verified traffic through the smart client
// (one retry) while a random node is SIGKILLed and later restarted empty.
// Zero requests may fail, and afterwards every key must sit on exactly its
// two replicas.
func TestChaosZeroFailedRequests(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test runs real processes for ~10s")
	}
	procs, _ := startReplicated(t, 5, 2)
	all := addrsOf(procs)
	c, err := smart.New(all, smart.Options{Retries: 1, Timeout: time.Second, RefreshInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	const keys = 2000
	done := make(chan loadgen.Summary)
	go func() {
		sum, err := loadgen.Run(c, loadgen.Config{
			Workers: 16, Keys: keys, ReadRatio: 0.8,
			Duration: 8 * time.Second, Report: time.Second, Out: logWriter{t},
		})
		if err != nil {
			t.Error(err)
		}
		done <- sum
	}()

	time.Sleep(3 * time.Second) // preload plus some steady traffic
	victim := procs[rand.IntN(len(procs))]
	t.Logf(">>> SIGKILL %s", victim.addr)
	victim.kill()
	time.Sleep(3 * time.Second)
	t.Logf(">>> restarting %s with an empty store", victim.addr)
	victim.restart(t)

	sum := <-done
	t.Log(sum)
	if sum.Errors > 0 {
		t.Fatalf("%d requests failed after one retry; first: %s", sum.Errors, sum.FirstError)
	}
	if sum.Retries == 0 {
		t.Fatal("no request needed a retry: the kill never hit traffic")
	}

	bus := rpc.NewClients(500 * time.Millisecond)
	defer bus.Close()
	names := make([]string, keys)
	for i := range names {
		names[i] = fmt.Sprintf("load:%d", i)
	}
	took := waitPlaced(t, bus, all, names, "placement after chaos")
	t.Logf("every key on exactly its 2 replicas %v after the run", took.Round(time.Millisecond))
}
