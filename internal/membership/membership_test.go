package membership

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// fakeNet is an in-memory transport where nodes can be taken down.
type fakeNet struct {
	mu   sync.Mutex
	down map[string]bool
}

func (f *fakeNet) setDown(addr string, down bool) {
	f.mu.Lock()
	f.down[addr] = down
	f.mu.Unlock()
}

func (f *fakeNet) Ping(addr string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[addr] {
		return errors.New("unreachable")
	}
	return nil
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDetectsDeathAndRecovery(t *testing.T) {
	net := &fakeNet{down: map[string]bool{}}
	l := New("a", []string{"a", "b", "c"}, net, Config{Interval: 10 * time.Millisecond, Timeout: 50 * time.Millisecond})
	var mu sync.Mutex
	var changes [][]string
	l.OnChange(func(alive []string) {
		mu.Lock()
		changes = append(changes, alive)
		mu.Unlock()
	})
	l.Start()
	defer l.Stop()

	if got := l.Alive(); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("initial Alive = %v", got)
	}
	start := time.Now()
	net.setDown("b", true)
	waitFor(t, "b dead", func() bool { return slices.Equal(l.Alive(), []string{"a", "c"}) })
	t.Logf("b declared dead after %v", time.Since(start).Round(time.Millisecond))

	net.setDown("b", false)
	waitFor(t, "b back", func() bool { return slices.Equal(l.Alive(), []string{"a", "b", "c"}) })

	mu.Lock()
	defer mu.Unlock()
	if len(changes) != 2 || !slices.Equal(changes[0], []string{"a", "c"}) {
		t.Fatalf("OnChange calls = %v, want [a c] then [a b c]", changes)
	}
}

// A single missed ping is not enough to declare a node dead.
func TestBriefBlipIsTolerated(t *testing.T) {
	net := &fakeNet{down: map[string]bool{}}
	l := New("a", []string{"a", "b"}, net, Config{Interval: 10 * time.Millisecond, Timeout: 200 * time.Millisecond})
	l.Start()
	defer l.Stop()
	net.setDown("b", true)
	time.Sleep(50 * time.Millisecond)
	net.setDown("b", false)
	time.Sleep(50 * time.Millisecond)
	for _, m := range l.Members() {
		if m.State != Alive {
			t.Fatalf("%s is %v after a brief blip", m.Addr, m.State)
		}
	}
}
