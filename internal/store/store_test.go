package store

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock lets tests move time without sleeping.
func withClock(s *Store, start int64) *atomic.Int64 {
	var now atomic.Int64
	now.Store(start)
	s.now = now.Load
	return &now
}

func TestSetGetDel(t *testing.T) {
	s := New()
	s.Set("a", []byte("1"), 0)
	if v, exp, ok := s.Get("a"); !ok || string(v) != "1" || exp != 0 {
		t.Fatalf("Get = %q, %d, %v", v, exp, ok)
	}
	s.Set("a", []byte("2"), 0)
	if v, _, _ := s.Get("a"); string(v) != "2" {
		t.Fatalf("overwrite: got %q", v)
	}
	if !s.Del("a") {
		t.Fatal("Del of live key = false")
	}
	if s.Del("a") {
		t.Fatal("Del of missing key = true")
	}
	if _, _, ok := s.Get("a"); ok {
		t.Fatal("key still present after Del")
	}
}

func TestApplyAndLookup(t *testing.T) {
	s := New()
	if s.Apply("k", Entry{Val: []byte("v"), ExpireAt: s.Now() + 1000, Version: 3}) {
		t.Fatal("Apply on empty key reported a live value")
	}
	e, ok := s.Lookup("k")
	if !ok || string(e.Val) != "v" || e.Version != 3 {
		t.Fatalf("Lookup = %+v, %v", e, ok)
	}
	if !s.Apply("k", Entry{Deleted: true, Version: 4}) {
		t.Fatal("delete did not report the live value")
	}
	if _, ok := s.Lookup("k"); ok {
		t.Fatal("key present after delete")
	}
}

func TestLazyExpiry(t *testing.T) {
	s := New()
	now := withClock(s, 1000)
	s.Set("k", []byte("v"), 1500)

	now.Store(1499)
	if _, exp, ok := s.Get("k"); !ok || exp != 1500 {
		t.Fatal("expired before deadline")
	}
	now.Store(1500)
	if _, _, ok := s.Get("k"); ok {
		t.Fatal("still readable at deadline")
	}
	if s.Len() != 0 {
		t.Fatal("expired key not removed on read")
	}
}

func TestDelExpiredReportsFalse(t *testing.T) {
	s := New()
	now := withClock(s, 1000)
	s.Set("k", []byte("v"), 1100)
	now.Store(2000)
	if s.Del("k") {
		t.Fatal("Del of expired key = true")
	}
}

func TestSweep(t *testing.T) {
	s := New()
	now := withClock(s, 1000)
	for i := 0; i < 100; i++ {
		exp := int64(0)
		if i%2 == 0 {
			exp = 1500
		}
		s.Set(fmt.Sprint(i), []byte("v"), exp)
	}
	now.Store(2000)
	if n := s.Sweep(); n != 50 {
		t.Fatalf("Sweep removed %d, want 50", n)
	}
	if s.Len() != 50 {
		t.Fatalf("Len = %d, want 50", s.Len())
	}
}

func TestSweeperRunsInBackground(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("k", []byte("v"), s.Now()+10)
	s.StartSweeper(5 * time.Millisecond)
	deadline := time.Now().Add(time.Second)
	for s.Len() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("sweeper never removed expired key")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestConcurrentAccess(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				k := fmt.Sprintf("%d-%d", g, i%50)
				s.Set(k, []byte("v"), s.Now()+int64(i%3))
				s.Get(k)
				if i%7 == 0 {
					s.Del(k)
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() { defer wg.Done(); s.Sweep() }()
	wg.Wait()
}
