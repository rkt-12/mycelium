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
