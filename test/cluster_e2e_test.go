package test

import (
	"fmt"
	"strings"
	"testing"
)

// Three real node processes form one logical cache: a key written through
// any node is readable through every other node.
func TestStaticClusterEndToEnd(t *testing.T) {
	bin := buildNode(t)
	addrs := []string{freeAddr(t), freeAddr(t), freeAddr(t)}
	peers := strings.Join(addrs, ",")
	clients := make([]*client, len(addrs))
	for i, a := range addrs {
		startNode(t, bin, a, "-peers", peers)
		clients[i] = dial(t, a)
	}

	const n = 300
	for i := 0; i < n; i++ {
		if got := clients[i%3].do(t, "SET", fmt.Sprint("k", i), fmt.Sprint("v", i)); got != "+OK" {
			t.Fatalf("SET k%d = %q", i, got)
		}
	}
	for i := 0; i < n; i++ {
		for _, c := range clients {
			if got := c.do(t, "GET", fmt.Sprint("k", i)); got != fmt.Sprint("v", i) {
				t.Fatalf("GET k%d = %q", i, got)
			}
		}
	}
	keys := make([]string, 0, n)
	for i := 0; i < n; i++ {
		keys = append(keys, fmt.Sprint("k", i))
	}
	if got := clients[1].do(t, append([]string{"DEL"}, keys...)...); got != fmt.Sprintf(":%d", n) {
		t.Fatalf("DEL across nodes = %q", got)
	}
}
