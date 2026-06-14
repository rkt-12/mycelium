package loadgen

import (
	"bytes"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// memCache is an in-memory Cache that can be told to fail or lie.
type memCache struct {
	mu      sync.Mutex
	m       map[string]string
	failing bool
	stale   bool
}

func (c *memCache) Get(k string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failing {
		return "", false, errors.New("down")
	}
	if c.stale {
		return "old", true, nil
	}
	v, ok := c.m[k]
	return v, ok, nil
}

func (c *memCache) Set(k, v string, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[k] = v
	return nil
}

func (c *memCache) Retries() int64  { return 0 }
func (c *memCache) Nodes() []string { return []string{"a"} }

func cfg(out *bytes.Buffer) Config {
	return Config{Workers: 4, Keys: 100, ReadRatio: 0.8, Duration: 150 * time.Millisecond, Report: 50 * time.Millisecond, Out: out}
}

func TestHealthyRunHasNoErrorsOrStaleReads(t *testing.T) {
	var out bytes.Buffer
	sum, err := Run(&memCache{m: map[string]string{}}, cfg(&out))
	if err != nil {
		t.Fatal(err)
	}
	if sum.Ops == 0 || sum.Errors != 0 || sum.Stale != 0 {
		t.Fatalf("summary = %v", sum)
	}
	if !strings.Contains(out.String(), "ops/s=") {
		t.Fatalf("no progress lines:\n%s", out.String())
	}
}

func TestCountsErrorsAndStaleReads(t *testing.T) {
	c := &memCache{m: map[string]string{}}
	go func() {
		time.Sleep(30 * time.Millisecond)
		c.mu.Lock()
		c.stale = true
		c.mu.Unlock()
		time.Sleep(30 * time.Millisecond)
		c.mu.Lock()
		c.failing = true
		c.mu.Unlock()
	}()
	sum, err := Run(c, cfg(&bytes.Buffer{}))
	if err != nil {
		t.Fatal(err)
	}
	if sum.Errors == 0 || sum.Stale == 0 || sum.FirstError == "" {
		t.Fatalf("errors and stale reads not counted: %v", sum)
	}
}

func TestPercentile(t *testing.T) {
	var s []time.Duration
	for i := 1; i <= 100; i++ {
		s = append(s, time.Duration(i))
	}
	if Percentile(s, 50) != 50 || Percentile(s, 99) != 99 || Percentile(nil, 99) != 0 {
		t.Fatalf("p50=%v p99=%v", Percentile(s, 50), Percentile(s, 99))
	}
}
