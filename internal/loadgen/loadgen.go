// Package loadgen drives a mixed read/write workload through the smart
// client and checks every answer.
//
// Each worker owns a disjoint slice of the key space, so it knows the last
// value it wrote to each key and can tell a correct read from a stale one.
// A request that fails after the client's retries counts as an error.
package loadgen

import (
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Cache is the part of client.Client the generator uses.
type Cache interface {
	Get(key string) (string, bool, error)
	Set(key, val string, ttl time.Duration) error
	Retries() int64
	Nodes() []string
}

type Config struct {
	Workers   int
	Keys      int // total keys, split across workers
	ReadRatio float64
	Duration  time.Duration
	Report    time.Duration // interval between progress lines
	Out       io.Writer
}

type Summary struct {
	Ops, Errors, Stale, Retries int64
	P50, P99, Max               time.Duration
	FirstError                  string
}

func (s Summary) String() string {
	return fmt.Sprintf("SUMMARY ops=%d errors=%d stale=%d retries=%d p50=%v p99=%v max=%v",
		s.Ops, s.Errors, s.Stale, s.Retries, s.P50, s.P99, s.Max)
}

type interval struct {
	mu        sync.Mutex
	lat       []time.Duration
	ops, errs int64
	stale     int64
}

func (iv *interval) record(d time.Duration, err, stale bool) {
	iv.mu.Lock()
	iv.lat = append(iv.lat, d)
	iv.ops++
	if err {
		iv.errs++
	}
	if stale {
		iv.stale++
	}
	iv.mu.Unlock()
}

// take returns the interval's samples and resets it.
func (iv *interval) take() (lat []time.Duration, ops, errs, stale int64) {
	iv.mu.Lock()
	defer iv.mu.Unlock()
	lat, ops, errs, stale = iv.lat, iv.ops, iv.errs, iv.stale
	iv.lat, iv.ops, iv.errs, iv.stale = nil, 0, 0, 0
	return
}

// Percentile returns the p-th percentile (0..100) of sorted samples.
func Percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(float64(len(sorted)-1) * p / 100)
	return sorted[i]
}

func key(i int) string { return fmt.Sprintf("load:%d", i) }

// Run preloads every key, then runs the workload for cfg.Duration.
func Run(c Cache, cfg Config) (Summary, error) {
	if cfg.Workers <= 0 || cfg.Keys < cfg.Workers {
		return Summary{}, fmt.Errorf("need workers > 0 and keys >= workers")
	}
	out := cfg.Out
	if out == nil {
		out = io.Discard
	}
	// last[i] is the value most recently written to key i; only the owning
	// worker (i % Workers) touches it.
	last := make([]string, cfg.Keys)
	for i := range last {
		last[i] = "v0"
		if err := c.Set(key(i), last[i], 0); err != nil {
			return Summary{}, fmt.Errorf("preload %s: %w", key(i), err)
		}
	}
	fmt.Fprintf(out, "preloaded %d keys across %d nodes\n", cfg.Keys, len(c.Nodes()))

	var cur interval
	var all []time.Duration
	var sum Summary
	var firstErr atomic.Value
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 42))
			seq := 0
			for {
				select {
				case <-stop:
					return
				default:
				}
				i := w + cfg.Workers*rng.IntN(cfg.Keys/cfg.Workers)
				start := time.Now()
				var err error
				stale := false
				if rng.Float64() < cfg.ReadRatio {
					var v string
					var ok bool
					v, ok, err = c.Get(key(i))
					stale = err == nil && (!ok || v != last[i])
				} else {
					seq++
					v := fmt.Sprintf("w%d-%d", w, seq)
					if err = c.Set(key(i), v, 0); err == nil {
						last[i] = v
					}
				}
				if err != nil {
					firstErr.CompareAndSwap(nil, fmt.Sprintf("%s: %v", key(i), err))
				}
				cur.record(time.Since(start), err != nil, stale)
			}
		}()
	}

	report := func(elapsed time.Duration, final bool) {
		lat, ops, errs, stale := cur.take()
		slices.Sort(lat)
		all = append(all, lat...)
		sum.Ops, sum.Errors, sum.Stale = sum.Ops+ops, sum.Errors+errs, sum.Stale+stale
		if final {
			return
		}
		fmt.Fprintf(out, "t=%-4v ops/s=%-6.0f errors=%d stale=%d retries=%d p50=%v p99=%v nodes=%d\n",
			elapsed.Round(time.Second), float64(ops)/cfg.Report.Seconds(), errs, stale, c.Retries(),
			Percentile(lat, 50).Round(time.Microsecond), Percentile(lat, 99).Round(time.Microsecond), len(c.Nodes()))
	}
	start := time.Now()
	tick := time.NewTicker(cfg.Report)
	for time.Since(start) < cfg.Duration {
		<-tick.C
		report(time.Since(start), false)
	}
	tick.Stop()
	close(stop)
	wg.Wait()
	report(time.Since(start), true)

	slices.Sort(all)
	sum.Retries = c.Retries()
	sum.P50, sum.P99 = Percentile(all, 50), Percentile(all, 99)
	if len(all) > 0 {
		sum.Max = all[len(all)-1]
	}
	if v := firstErr.Load(); v != nil {
		sum.FirstError = v.(string)
	}
	return sum, nil
}
