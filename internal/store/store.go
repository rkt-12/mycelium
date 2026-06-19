// Package store is a sharded in-memory key/value store with TTL expiry,
// versioned last-write-wins updates (so replicas converge whatever order
// writes arrive in), and optional LRU/LFU eviction under a memory cap.
package store

import (
	"bytes"
	"hash/fnv"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

const nShards = 64

// DefaultGrace is how long dead entries (expired or deleted) keep their
// version after dying. A replicated write delayed longer than this could
// resurrect a key.
const DefaultGrace = 30 * time.Second

// Entry is a key's full state as replicated between nodes.
type Entry struct {
	Val []byte
	// ExpireAt is an absolute unix-ms deadline (0 = never). Absolute, not a
	// duration, so every replica of a key expires at the same instant.
	ExpireAt int64
	// Version orders writes: a replica keeps the highest version it has seen.
	Version int64
	// Deleted marks a tombstone, which outranks older writes like any value.
	Deleted bool
}

// Live reports whether e holds a readable value at time now.
func (e Entry) Live(now int64) bool {
	return !e.Deleted && (e.ExpireAt == 0 || e.ExpireAt > now)
}

// Policy chooses what to evict when the store is over MaxBytes.
type Policy int

const (
	NoEviction Policy = iota // MaxBytes is ignored
	LRU                      // least recently used
	LFU                      // least frequently used, decaying with idle time
)

const (
	// entryOverhead approximates per-key bookkeeping (map slot, item, headers).
	entryOverhead = 64
	// evictionSamples is how many keys are compared per eviction. Like Redis,
	// this approximates LRU/LFU without a global list every read must lock.
	evictionSamples = 10
	// lfuDecay halves a key's frequency for each period it goes unread.
	lfuDecay = time.Minute
)

// item is a stored entry plus access statistics, updated atomically so
// reads only need the shard's read lock.
type item struct {
	e      Entry
	access atomic.Int64  // unix ms of last access
	freq   atomic.Uint32 // LFU counter
}

func size(k string, e Entry) int64 { return int64(len(k) + len(e.Val) + entryOverhead) }

type shard struct {
	mu sync.RWMutex
	m  map[string]*item
}

// Store splits keys over shards so writers on different keys rarely contend.
type Store struct {
	Grace    time.Duration
	MaxBytes int64 // approximate memory cap for keys and values; 0 = none
	Policy   Policy

	shards    [nShards]shard
	used      atomic.Int64
	evictions atomic.Int64
	evictMu   sync.Mutex
	now       func() int64
	stop      chan struct{}
	closeOnce sync.Once
}

func New() *Store {
	s := &Store{
		Grace: DefaultGrace,
		now:   func() int64 { return time.Now().UnixMilli() },
		stop:  make(chan struct{}),
	}
	for i := range s.shards {
		s.shards[i].m = make(map[string]*item)
	}
	return s
}

func (s *Store) shardFor(k string) *shard {
	h := fnv.New32a()
	h.Write([]byte(k))
	return &s.shards[h.Sum32()%nShards]
}

// Now returns the store's clock in unix ms.
func (s *Store) Now() int64 { return s.now() }

// UsedBytes is the approximate memory held by keys and values.
func (s *Store) UsedBytes() int64 { return s.used.Load() }

// Evictions counts keys removed to stay under MaxBytes.
func (s *Store) Evictions() int64 { return s.evictions.Load() }

// frequency is the LFU counter after decay for idle time.
func (it *item) frequency(now int64) uint32 {
	idle := (now - it.access.Load()) / lfuDecay.Milliseconds()
	return it.freq.Load() >> min(max(idle, 0), 31)
}

func (it *item) touch(now int64) {
	if f := it.frequency(now); f < 1<<16 {
		it.freq.Store(f + 1)
	}
	it.access.Store(now)
}

// Raw returns whatever is stored for k, including tombstones and expired
// entries still within their grace period. It counts as an access for
// eviction: every read path, local or from a peer, comes through here.
func (s *Store) Raw(k string) (Entry, bool) {
	sh := s.shardFor(k)
	sh.mu.RLock()
	it, ok := sh.m[k]
	var e Entry
	if ok {
		e = it.e // copy under the lock: Apply updates it.e in place
		it.touch(s.now())
	}
	sh.mu.RUnlock()
	return e, ok
}

// Lookup returns k's entry if it holds a live value.
func (s *Store) Lookup(k string) (Entry, bool) {
	e, ok := s.Raw(k)
	if !ok || !e.Live(s.now()) {
		return Entry{}, false
	}
	return e, true
}

// Newer reports whether a supersedes b. Versions decide; equal versions
// (two nodes' clocks can tie) fall back to comparing content, so every
// replica picks the same winner whatever order the writes arrive in.
func Newer(a, b Entry) bool {
	if a.Version != b.Version {
		return a.Version > b.Version
	}
	if a.Deleted != b.Deleted {
		return a.Deleted
	}
	if a.ExpireAt != b.ExpireAt {
		return a.ExpireAt > b.ExpireAt
	}
	return bytes.Compare(a.Val, b.Val) > 0
}

// Apply stores e unless k already holds an equal or newer entry. It
// reports whether e was stored and whether k held a live value before.
func (s *Store) Apply(k string, e Entry) (applied, hadLive bool) {
	now := s.now()
	if e.Deleted {
		e.Val, e.ExpireAt = nil, now // the tombstone's grace period starts now
	}
	sh := s.shardFor(k)
	sh.mu.Lock()
	cur, found := sh.m[k]
	hadLive = found && cur.e.Live(now)
	if found && !Newer(e, cur.e) {
		sh.mu.Unlock()
		return false, hadLive
	}
	if found {
		s.used.Add(size(k, e) - size(k, cur.e))
		cur.e = e
		cur.touch(now)
	} else {
		it := &item{e: e}
		it.touch(now)
		sh.m[k] = it
		s.used.Add(size(k, e))
	}
	sh.mu.Unlock()
	s.evictIfNeeded()
	return true, hadLive
}

// evictIfNeeded removes sampled keys until the store fits in MaxBytes.
func (s *Store) evictIfNeeded() {
	if s.Policy == NoEviction || s.MaxBytes <= 0 || s.used.Load() <= s.MaxBytes {
		return
	}
	s.evictMu.Lock() // one evictor; other writers carry on
	defer s.evictMu.Unlock()
	for i := 0; s.used.Load() > s.MaxBytes && i < 100*nShards; i++ {
		s.evictOne()
	}
}

// evictOne samples keys across the whole store (one from each of a few
// random shards) and removes the worst candidate: dead entries first, then
// the least recently (LRU) or least frequently (LFU) used.
func (s *Store) evictOne() {
	now := s.now()
	var (
		victim string
		worst  *item
		from   *shard
	)
	for range evictionSamples {
		sh := &s.shards[rand.IntN(nShards)]
		sh.mu.RLock()
		for k, it := range sh.m { // Go starts map iteration at a random slot
			if worst == nil || s.worse(it, worst, now) {
				victim, worst, from = k, it, sh
			}
			break
		}
		sh.mu.RUnlock()
	}
	if worst == nil {
		return
	}
	from.mu.Lock()
	defer from.mu.Unlock()
	if from.m[victim] == worst { // not replaced since sampling
		delete(from.m, victim)
		s.used.Add(-size(victim, worst.e))
		s.evictions.Add(1)
	}
}

// worse reports whether a should be evicted before b.
func (s *Store) worse(a, b *item, now int64) bool {
	if la, lb := a.e.Live(now), b.e.Live(now); la != lb {
		return !la
	}
	if s.Policy == LFU {
		if fa, fb := a.frequency(now), b.frequency(now); fa != fb {
			return fa < fb
		}
	}
	return a.access.Load() < b.access.Load()
}

// Range calls fn for every stored entry, dead ones included, until fn
// returns false. Each shard is copied under its lock and fn runs unlocked,
// so fn may call back into the store. It does not count as an access.
func (s *Store) Range(fn func(k string, e Entry) bool) {
	type kv struct {
		k string
		e Entry
	}
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		batch := make([]kv, 0, len(sh.m))
		for k, it := range sh.m {
			batch = append(batch, kv{k, it.e})
		}
		sh.mu.RUnlock()
		for _, p := range batch {
			if !fn(p.k, p.e) {
				return
			}
		}
	}
}

// Drop removes k only if it still holds version, so a write that arrived
// after the caller read the entry is never thrown away.
func (s *Store) Drop(k string, version int64) bool {
	sh := s.shardFor(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if it, ok := sh.m[k]; ok && it.e.Version == version {
		delete(sh.m, k)
		s.used.Add(-size(k, it.e))
		return true
	}
	return false
}

// Sweep removes entries that have been dead for longer than Grace. Readers
// never see dead entries; sweeping just frees their memory.
func (s *Store) Sweep() int {
	cutoff, n := s.now()-s.Grace.Milliseconds(), 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for k, it := range sh.m {
			// A tombstone's ExpireAt is when it was deleted.
			if (it.e.Deleted || it.e.ExpireAt != 0) && it.e.ExpireAt <= cutoff {
				delete(sh.m, k)
				s.used.Add(-size(k, it.e))
				n++
			}
		}
		sh.mu.Unlock()
	}
	return n
}

// StartSweeper runs Sweep every interval until Close.
func (s *Store) StartSweeper(every time.Duration) {
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				s.Sweep()
			case <-s.stop:
				return
			}
		}
	}()
}

func (s *Store) Close() { s.closeOnce.Do(func() { close(s.stop) }) }

// Len counts stored entries, dead ones not yet swept included.
func (s *Store) Len() int {
	n := 0
	for i := range s.shards {
		s.shards[i].mu.RLock()
		n += len(s.shards[i].m)
		s.shards[i].mu.RUnlock()
	}
	return n
}
