// Package store is a sharded in-memory key/value store with TTL expiry.
package store

import (
	"hash/fnv"
	"sync"
	"time"
)

const nShards = 64

type entry struct {
	val []byte
	// expireAt is an absolute unix-ms deadline (0 = never). Absolute, not a
	// duration, so every replica of a key expires at the same instant.
	expireAt int64
	version  int64
}

// Entry is a key's full state as replicated between nodes.
type Entry struct {
	Val      []byte
	ExpireAt int64 // absolute unix ms, 0 = never
	Version  int64
	Deleted  bool
}

func (e entry) expired(now int64) bool { return e.expireAt != 0 && e.expireAt <= now }

type shard struct {
	mu sync.RWMutex
	m  map[string]entry
}

// Store splits keys over shards so writers on different keys rarely contend.
type Store struct {
	shards    [nShards]shard
	now       func() int64
	stop      chan struct{}
	closeOnce sync.Once
}

func New() *Store {
	s := &Store{now: func() int64 { return time.Now().UnixMilli() }, stop: make(chan struct{})}
	for i := range s.shards {
		s.shards[i].m = make(map[string]entry)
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

// Set stores v under k. expireAt is an absolute unix-ms deadline, 0 for none.
func (s *Store) Set(k string, v []byte, expireAt int64) {
	sh := s.shardFor(k)
	sh.mu.Lock()
	sh.m[k] = entry{val: v, expireAt: expireAt}
	sh.mu.Unlock()
}

// Get returns the live value for k and its expiry. Expired keys are removed.
func (s *Store) Get(k string) (v []byte, expireAt int64, ok bool) {
	sh := s.shardFor(k)
	sh.mu.RLock()
	e, found := sh.m[k]
	sh.mu.RUnlock()
	if !found {
		return nil, 0, false
	}
	if now := s.now(); e.expired(now) {
		sh.mu.Lock()
		// Recheck under the write lock: a concurrent Set may have replaced it.
		if cur, ok := sh.m[k]; ok && cur.expired(now) {
			delete(sh.m, k)
		}
		sh.mu.Unlock()
		return nil, 0, false
	}
	return e.val, e.expireAt, true
}

// Lookup returns the live entry for k, with its version.
func (s *Store) Lookup(k string) (Entry, bool) {
	sh := s.shardFor(k)
	sh.mu.RLock()
	e, found := sh.m[k]
	sh.mu.RUnlock()
	if !found || e.expired(s.now()) {
		return Entry{}, false
	}
	return Entry{Val: e.val, ExpireAt: e.expireAt, Version: e.version}, true
}

// Apply stores a replicated entry (or deletes, for Deleted) and reports
// whether a live value was present before.
func (s *Store) Apply(k string, e Entry) (hadLive bool) {
	sh := s.shardFor(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cur, found := sh.m[k]
	hadLive = found && !cur.expired(s.now())
	if e.Deleted {
		delete(sh.m, k)
	} else {
		sh.m[k] = entry{val: e.Val, expireAt: e.ExpireAt, version: e.Version}
	}
	return hadLive
}

// Del removes k and reports whether a live value was removed.
func (s *Store) Del(k string) bool {
	sh := s.shardFor(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, found := sh.m[k]
	if !found {
		return false
	}
	delete(sh.m, k)
	return !e.expired(s.now())
}

// Sweep deletes every expired key. Lazy expiry alone would leak keys that
// are never read again.
func (s *Store) Sweep() int {
	now, n := s.now(), 0
	for i := range s.shards {
		sh := &s.shards[i]
		sh.mu.Lock()
		for k, e := range sh.m {
			if e.expired(now) {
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

// Len counts stored keys, including expired ones not yet swept.
func (s *Store) Len() int {
	n := 0
	for i := range s.shards {
		s.shards[i].mu.RLock()
		n += len(s.shards[i].m)
		s.shards[i].mu.RUnlock()
	}
	return n
}
