// Package store is a sharded in-memory key/value store with TTL expiry and
// versioned last-write-wins updates, so replicas converge whatever order
// writes arrive in.
package store

import (
	"bytes"
	"hash/fnv"
	"sync"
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

type shard struct {
	mu sync.RWMutex
	m  map[string]Entry
}

// Store splits keys over shards so writers on different keys rarely contend.
type Store struct {
	Grace time.Duration

	shards    [nShards]shard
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
		s.shards[i].m = make(map[string]Entry)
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

// Raw returns whatever is stored for k, including tombstones and expired
// entries still within their grace period.
func (s *Store) Raw(k string) (Entry, bool) {
	sh := s.shardFor(k)
	sh.mu.RLock()
	e, ok := sh.m[k]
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
	defer sh.mu.Unlock()
	cur, found := sh.m[k]
	hadLive = found && cur.Live(now)
	if found && !Newer(e, cur) {
		return false, hadLive
	}
	sh.m[k] = e
	return true, hadLive
}

// Range calls fn for every stored entry, dead ones included, until fn
// returns false. Each shard is copied under its lock and fn runs unlocked,
// so fn may call back into the store.
func (s *Store) Range(fn func(k string, e Entry) bool) {
	type kv struct {
		k string
		e Entry
	}
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.RLock()
		batch := make([]kv, 0, len(sh.m))
		for k, e := range sh.m {
			batch = append(batch, kv{k, e})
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
	if e, ok := sh.m[k]; ok && e.Version == version {
		delete(sh.m, k)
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
		for k, e := range sh.m {
			// A tombstone's ExpireAt is when it was deleted.
			if (e.Deleted || e.ExpireAt != 0) && e.ExpireAt <= cutoff {
				delete(sh.m, k)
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
