package store

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// withClock lets tests move time without sleeping.
func withClock(s *Store, start int64) *atomic.Int64 {
	var now atomic.Int64
	now.Store(start)
	s.now = now.Load
	return &now
}

func val(v string, version int64) Entry { return Entry{Val: []byte(v), Version: version} }

func TestApplyAndLookup(t *testing.T) {
	s := New()
	if applied, had := s.Apply("k", val("1", 1)); !applied || had {
		t.Fatalf("first Apply = %v, %v", applied, had)
	}
	if e, ok := s.Lookup("k"); !ok || string(e.Val) != "1" || e.Version != 1 {
		t.Fatalf("Lookup = %+v, %v", e, ok)
	}
	if applied, had := s.Apply("k", Entry{Deleted: true, Version: 2}); !applied || !had {
		t.Fatalf("delete = %v, %v", applied, had)
	}
	if _, ok := s.Lookup("k"); ok {
		t.Fatal("key live after delete")
	}
	if _, had := s.Apply("k", Entry{Deleted: true, Version: 3}); had {
		t.Fatal("second delete reported a live value")
	}
}

func TestLastWriteWins(t *testing.T) {
	s := New()
	s.Apply("k", val("new", 10))
	if applied, _ := s.Apply("k", val("old", 5)); applied {
		t.Fatal("older version overwrote newer")
	}
	if applied, _ := s.Apply("k", val("new", 10)); applied {
		t.Fatal("identical entry re-applied")
	}
	if e, _ := s.Lookup("k"); string(e.Val) != "new" {
		t.Fatalf("value = %q, want new", e.Val)
	}
	// Order of arrival must not matter: every permutation converges.
	a, b := New(), New()
	for _, v := range []int64{3, 1, 2} {
		a.Apply("k", val(fmt.Sprint(v), v))
	}
	for _, v := range []int64{2, 3, 1} {
		b.Apply("k", val(fmt.Sprint(v), v))
	}
	ea, _ := a.Lookup("k")
	eb, _ := b.Lookup("k")
	if string(ea.Val) != "3" || string(eb.Val) != "3" {
		t.Fatalf("replicas diverged: %q vs %q", ea.Val, eb.Val)
	}
}

// Two coordinators can stamp the same version; replicas must still agree.
func TestEqualVersionsTieBreakDeterministically(t *testing.T) {
	a, b := New(), New()
	x, y := val("aaa", 7), val("zzz", 7)
	a.Apply("k", x)
	a.Apply("k", y)
	b.Apply("k", y)
	b.Apply("k", x)
	ea, _ := a.Lookup("k")
	eb, _ := b.Lookup("k")
	if string(ea.Val) != string(eb.Val) {
		t.Fatalf("replicas diverged on a version tie: %q vs %q", ea.Val, eb.Val)
	}
	if !Newer(Entry{Deleted: true, Version: 7}, y) {
		t.Fatal("a delete should win a version tie")
	}
}

// A delayed write older than a delete must not bring the key back.
func TestTombstoneBlocksResurrection(t *testing.T) {
	s := New()
	s.Apply("k", val("v", 1))
	s.Apply("k", Entry{Deleted: true, Version: 3})
	if applied, _ := s.Apply("k", val("stale", 2)); applied {
		t.Fatal("stale write resurrected a deleted key")
	}
	if applied, _ := s.Apply("k", val("fresh", 4)); !applied {
		t.Fatal("newer write after delete rejected")
	}
}

func TestExpiry(t *testing.T) {
	s := New()
	now := withClock(s, 1000)
	s.Apply("k", Entry{Val: []byte("v"), ExpireAt: 1500, Version: 1})
	now.Store(1499)
	if _, ok := s.Lookup("k"); !ok {
		t.Fatal("expired before deadline")
	}
	now.Store(1500)
	if _, ok := s.Lookup("k"); ok {
		t.Fatal("still readable at deadline")
	}
}

func TestSweepWaitsForGrace(t *testing.T) {
	s := New()
	s.Grace = time.Second
	now := withClock(s, 1000)
	for i := 0; i < 100; i++ {
		e := val("v", 1)
		if i%2 == 0 {
			e.ExpireAt = 1500
		}
		s.Apply(fmt.Sprint(i), e)
	}
	s.Apply("gone", Entry{Deleted: true, Version: 1}) // tombstone dies at t=1000
	now.Store(2400)
	if n := s.Sweep(); n != 1 {
		t.Fatalf("Sweep within grace removed %d, want only the tombstone", n)
	}
	now.Store(2500)
	if n := s.Sweep(); n != 50 {
		t.Fatalf("Sweep after grace removed %d, want 50", n)
	}
	if s.Len() != 50 {
		t.Fatalf("Len = %d, want 50", s.Len())
	}
}

func TestSweeperRunsInBackground(t *testing.T) {
	s := New()
	s.Grace = 0
	defer s.Close()
	s.Apply("k", Entry{Val: []byte("v"), ExpireAt: s.Now() + 10, Version: 1})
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
				k := fmt.Sprintf("%d", i%50)
				s.Apply(k, Entry{Val: []byte("v"), ExpireAt: s.Now() + int64(i%3), Version: int64(i)})
				s.Lookup(k)
				if i%7 == 0 {
					s.Apply(k, Entry{Deleted: true, Version: int64(i)})
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() { defer wg.Done(); s.Sweep() }()
	wg.Wait()
}

func TestRangeVisitsEverything(t *testing.T) {
	s := New()
	for i := 0; i < 500; i++ {
		s.Apply(fmt.Sprint(i), val("v", 1))
	}
	s.Apply("gone", Entry{Deleted: true, Version: 2})
	seen := map[string]bool{}
	s.Range(func(k string, e Entry) bool {
		seen[k] = true
		s.Lookup(k) // re-entering the store must not deadlock
		return true
	})
	if len(seen) != 501 || !seen["gone"] {
		t.Fatalf("Range saw %d keys (tombstone included: %v)", len(seen), seen["gone"])
	}
	n := 0
	s.Range(func(string, Entry) bool { n++; return n < 10 })
	if n != 10 {
		t.Fatalf("Range did not stop early: %d calls", n)
	}
}

func TestDropOnlyMatchingVersion(t *testing.T) {
	s := New()
	s.Apply("k", val("v", 5))
	if s.Drop("k", 4) {
		t.Fatal("dropped a newer write")
	}
	if !s.Drop("k", 5) {
		t.Fatal("did not drop matching version")
	}
	if _, ok := s.Raw("k"); ok {
		t.Fatal("key still present")
	}
}

// fill writes n keys with 100-byte values and returns their names.
func fill(s *Store, prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s%d", prefix, i)
		s.Apply(keys[i], Entry{Val: make([]byte, 100), Version: 1})
	}
	return keys
}

func TestMemoryAccounting(t *testing.T) {
	s := New()
	s.Apply("k", Entry{Val: make([]byte, 100), Version: 1})
	if got := s.UsedBytes(); got != 1+100+entryOverhead {
		t.Fatalf("used = %d", got)
	}
	s.Apply("k", Entry{Val: make([]byte, 10), Version: 2})
	if got := s.UsedBytes(); got != 1+10+entryOverhead {
		t.Fatalf("used after shrink = %d", got)
	}
	s.Drop("k", 2)
	if s.UsedBytes() != 0 {
		t.Fatalf("used after drop = %d", s.UsedBytes())
	}
}

func TestNoEvictionIgnoresCap(t *testing.T) {
	s := New()
	s.MaxBytes = 1000
	fill(s, "k", 100)
	if s.Len() != 100 || s.Evictions() != 0 {
		t.Fatalf("len=%d evictions=%d with NoEviction", s.Len(), s.Evictions())
	}
}

// Under a cap, LRU keeps memory bounded and keeps the keys being read.
func TestLRUKeepsRecentlyUsed(t *testing.T) {
	s := New()
	s.Policy, s.MaxBytes = LRU, 200*(100+entryOverhead+5)
	now := withClock(s, 1000)
	hot := fill(s, "hot", 100)
	for i := 0; i < 20; i++ { // cold keys stream in while hot ones stay in use
		now.Add(10)
		for _, k := range hot {
			s.Lookup(k)
		}
		now.Add(10)
		fill(s, fmt.Sprintf("cold%d-", i), 50)
	}
	if s.UsedBytes() > s.MaxBytes {
		t.Fatalf("used %d over cap %d", s.UsedBytes(), s.MaxBytes)
	}
	kept := 0
	for _, k := range hot {
		if _, ok := s.Lookup(k); ok {
			kept++
		}
	}
	t.Logf("LRU kept %d/100 hot keys, %d evictions", kept, s.Evictions())
	// Sampled LRU is approximate: it keeps most of the hot set (~75%),
	// where random eviction over 900 evictions would keep almost none.
	if kept < 60 {
		t.Fatalf("LRU kept only %d of 100 hot keys", kept)
	}
}

// LFU keeps keys read often even if a burst of one-off reads is more recent.
func TestLFUKeepsFrequentlyUsed(t *testing.T) {
	s := New()
	s.Policy, s.MaxBytes = LFU, 200*(100+entryOverhead+5)
	now := withClock(s, 1000)
	popular := fill(s, "pop", 100)
	for r := 0; r < 20; r++ {
		for _, k := range popular {
			s.Lookup(k)
		}
	}
	for i := 0; i < 20; i++ {
		now.Add(10)
		scan := fill(s, fmt.Sprintf("scan%d-", i), 50)
		for _, k := range scan { // read once, more recently than popular keys
			s.Lookup(k)
		}
	}
	kept := 0
	for _, k := range popular {
		if _, ok := s.Lookup(k); ok {
			kept++
		}
	}
	t.Logf("LFU kept %d/100 popular keys through a scan, %d evictions", kept, s.Evictions())
	if kept < 60 { // approximate, as for LRU
		t.Fatalf("LFU kept only %d of 100 popular keys", kept)
	}
}

func TestLFUDecaysWithIdleTime(t *testing.T) {
	s := New()
	now := withClock(s, 0)
	s.Apply("k", val("v", 1))
	for i := 0; i < 15; i++ {
		s.Lookup("k")
	}
	sh := s.shardFor("k")
	it := sh.m["k"]
	if f := it.frequency(now.Load()); f != 16 {
		t.Fatalf("freq = %d, want 16", f)
	}
	now.Add(2 * lfuDecay.Milliseconds())
	if f := it.frequency(now.Load()); f != 4 {
		t.Fatalf("freq after 2 idle periods = %d, want 4", f)
	}
}

func TestEvictionPrefersDeadEntries(t *testing.T) {
	s := New()
	s.Policy = LRU
	now := withClock(s, 1000)
	s.Apply("live", Entry{Val: []byte("v"), Version: 1})
	now.Add(10)
	s.Apply("expired", Entry{Val: []byte("v"), ExpireAt: 1005, Version: 1}) // already dead, but newest
	// With only two keys, 10 samples almost surely see both.
	s.evictOne()
	if _, ok := s.Raw("live"); !ok {
		t.Fatal("evicted a live key before a dead one")
	}
}
