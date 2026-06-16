package ring

import (
	"fmt"
	"slices"
	"testing"
)

var three = []string{"10.0.0.1:6380", "10.0.0.2:6380", "10.0.0.3:6380"}

func TestEmptyRing(t *testing.T) {
	if got := New(nil, 0).Owner("k"); got != "" {
		t.Fatalf("Owner on empty ring = %q", got)
	}
}

func TestSingleNodeOwnsEverything(t *testing.T) {
	r := New([]string{"a"}, 16)
	for i := 0; i < 100; i++ {
		if r.Owner(fmt.Sprint(i)) != "a" {
			t.Fatal("key not owned by only node")
		}
	}
}

func TestOwnerIsAMember(t *testing.T) {
	r := New(three, 0)
	for i := 0; i < 1000; i++ {
		if !slices.Contains(three, r.Owner(fmt.Sprint("key", i))) {
			t.Fatal("owner not in member list")
		}
	}
}

func TestOrderIndependentAndDeduped(t *testing.T) {
	a := New(three, 64)
	b := New([]string{three[2], three[0], three[1], three[0]}, 64)
	if !slices.Equal(a.Nodes(), b.Nodes()) {
		t.Fatalf("nodes differ: %v vs %v", a.Nodes(), b.Nodes())
	}
	for i := 0; i < 1000; i++ {
		k := fmt.Sprint("key", i)
		if a.Owner(k) != b.Owner(k) {
			t.Fatalf("owner of %s differs between equivalent rings", k)
		}
	}
}

func TestReplicas(t *testing.T) {
	r := New(three, 32)
	for i := 0; i < 1000; i++ {
		k := fmt.Sprint("key", i)
		reps := r.Replicas(k, 2)
		if len(reps) != 2 || reps[0] != r.Owner(k) || reps[0] == reps[1] {
			t.Fatalf("Replicas(%s, 2) = %v, owner %s", k, reps, r.Owner(k))
		}
		if all := r.Replicas(k, 10); len(all) != 3 {
			t.Fatalf("Replicas(%s, 10) = %v, want all 3 nodes", k, all)
		}
	}
	if got := New(nil, 0).Replicas("k", 2); len(got) != 0 {
		t.Fatalf("empty ring Replicas = %v", got)
	}
}

func TestWrapAround(t *testing.T) {
	r := New(three, 8)
	// A key hashing past the last point must land on the first one.
	last := r.points[len(r.points)-1].hash
	for i := 0; ; i++ {
		k := fmt.Sprint("wrap", i)
		if Hash(k) > last {
			if got := r.Owner(k); got != r.points[0].node {
				t.Fatalf("wrapped key owned by %s, want %s", got, r.points[0].node)
			}
			return
		}
	}
}

// Arcs tile the whole ring, and each node's share matches the keys it owns.
func TestArcsCoverRing(t *testing.T) {
	r := New(three, DefaultVNodes)
	share := map[string]float64{}
	total := 0.0
	for _, a := range r.Arcs() {
		size := a.End - a.Start
		if size < 0 {
			size += 1 // wrap-around arc
		}
		share[a.Node] += size
		total += size
	}
	if total < 0.9999 || total > 1.0001 {
		t.Fatalf("arcs cover %.6f of the ring, want 1", total)
	}
	owned := map[string]int{}
	const n = 60000
	for i := 0; i < n; i++ {
		owned[r.Owner(fmt.Sprint("k", i))]++
	}
	for _, node := range three {
		if got := float64(owned[node]) / n; got < share[node]-0.02 || got > share[node]+0.02 {
			t.Errorf("%s owns %.3f of keys but %.3f of the arcs", node, got, share[node])
		}
	}
}
