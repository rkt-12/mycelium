// Package ring implements consistent hashing with virtual nodes.
//
// Each node is placed on a 64-bit hash ring many times (virtual nodes). A key
// belongs to the first virtual node clockwise from the key's hash. Adding or
// removing a node only moves the keys in the arcs that node gains or loses,
// about 1/N of them, unlike hash(key) % N, which moves almost all of them.
package ring

import (
	"cmp"
	"hash/fnv"
	"slices"
	"sort"
	"strconv"
)

// DefaultVNodes balances evenness of key spread against ring size.
const DefaultVNodes = 128

type point struct {
	hash uint64
	node string
}

// Ring is immutable; build a new one when membership changes.
type Ring struct {
	points []point
	nodes  []string
}

// New builds a ring. The result depends only on the set of nodes, not on
// their order, so every node that knows the same members agrees on owners.
func New(nodes []string, vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = DefaultVNodes
	}
	uniq := slices.Clone(nodes)
	slices.Sort(uniq)
	uniq = slices.Compact(uniq)

	r := &Ring{nodes: uniq, points: make([]point, 0, len(uniq)*vnodes)}
	for _, n := range uniq {
		for i := 0; i < vnodes; i++ {
			r.points = append(r.points, point{Hash(n + "#" + strconv.Itoa(i)), n})
		}
	}
	// Tie-break on name so a hash collision still sorts the same everywhere.
	slices.SortFunc(r.points, func(a, b point) int {
		return cmp.Or(cmp.Compare(a.hash, b.hash), cmp.Compare(a.node, b.node))
	})
	return r
}

// Owner returns the node responsible for key, or "" if the ring is empty.
func (r *Ring) Owner(key string) string {
	if len(r.points) == 0 {
		return ""
	}
	return r.points[r.search(key)].node
}

// Replicas returns the n distinct nodes that hold key: its owner first, then
// the next distinct nodes clockwise. Fewer if the ring has fewer members.
func (r *Ring) Replicas(key string, n int) []string {
	n = min(n, len(r.nodes))
	out := make([]string, 0, n)
	if n <= 0 {
		return out
	}
	for i, start := 0, r.search(key); len(out) < n; i++ {
		node := r.points[(start+i)%len(r.points)].node
		if !slices.Contains(out, node) {
			out = append(out, node)
		}
	}
	return out
}

// search finds the first point clockwise from key's hash.
func (r *Ring) search(key string) int {
	h := Hash(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0 // wrap around
	}
	return i
}

// Arc is a slice of the hash space, as fractions of the full ring in [0,1),
// owned by Node: keys hashing into (Start, End] belong to it.
type Arc struct {
	Start, End float64
	Node       string
}

// Arcs returns the ring's ownership arcs in clockwise order. The first arc
// wraps around zero, so its Start is greater than its End.
func (r *Ring) Arcs() []Arc {
	const full = float64(1<<63) * 2
	out := make([]Arc, len(r.points))
	for i, p := range r.points {
		prev := r.points[(i-1+len(r.points))%len(r.points)]
		out[i] = Arc{Start: float64(prev.hash) / full, End: float64(p.hash) / full, Node: p.node}
	}
	return out
}

// Nodes returns the members in sorted order.
func (r *Ring) Nodes() []string { return slices.Clone(r.nodes) }

// Hash is FNV-1a followed by a murmur3 finalizer: FNV alone clusters similar
// strings like "node#1", "node#2", which skews virtual node placement.
func Hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}
