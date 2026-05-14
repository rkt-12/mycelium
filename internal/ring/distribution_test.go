package ring

import (
	"fmt"
	"testing"
)

func nodes(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("10.0.0.%d:6380", i+1)
	}
	return out
}

func keys(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("user:%d:session", i)
	}
	return out
}

// With 128 virtual nodes each member should get close to 1/N of the keys.
func TestDistributionIsEven(t *testing.T) {
	ns, ks := nodes(5), keys(100_000)
	r := New(ns, DefaultVNodes)
	count := map[string]int{}
	for _, k := range ks {
		count[r.Owner(k)]++
	}
	mean := float64(len(ks)) / float64(len(ns))
	for _, n := range ns {
		dev := (float64(count[n]) - mean) / mean
		t.Logf("%s: %d keys (%+.1f%%)", n, count[n], dev*100)
		if dev > 0.25 || dev < -0.25 {
			t.Errorf("%s holds %d keys, more than 25%% off the mean %.0f", n, count[n], mean)
		}
	}
}

// Adding a sixth node should move about 1/6 of keys, all of them to the new
// node. Modulo hashing would move about 5/6.
func TestAddNodeMovesMinimalKeys(t *testing.T) {
	ns, ks := nodes(6), keys(100_000)
	before, after := New(ns[:5], DefaultVNodes), New(ns, DefaultVNodes)
	moved, modMoved := 0, 0
	for _, k := range ks {
		if o := after.Owner(k); o != before.Owner(k) {
			moved++
			if o != ns[5] {
				t.Fatalf("%s moved between old nodes, not to the new one", k)
			}
		}
		if Hash(k)%5 != Hash(k)%6 {
			modMoved++
		}
	}
	frac := float64(moved) / float64(len(ks))
	t.Logf("consistent hashing moved %.1f%%, modulo would move %.1f%%",
		frac*100, float64(modMoved)/float64(len(ks))*100)
	if frac < 0.10 || frac > 0.25 {
		t.Fatalf("moved %.1f%% of keys, want about 16.7%%", frac*100)
	}
}

// Removing a node should move only the keys that node owned.
func TestRemoveNodeMovesOnlyItsKeys(t *testing.T) {
	ns, ks := nodes(5), keys(50_000)
	before, after := New(ns, DefaultVNodes), New(ns[1:], DefaultVNodes)
	for _, k := range ks {
		was, now := before.Owner(k), after.Owner(k)
		if was != ns[0] && was != now {
			t.Fatalf("%s moved from %s to %s though %s was not removed", k, was, now, was)
		}
	}
}
