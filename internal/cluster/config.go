// Package cluster holds cluster membership and node-to-node plumbing.
package cluster

import (
	"fmt"
	"net"
	"slices"
	"strings"
)

// Config is a static cluster: every node is started with the same peer list.
// A node is identified by the address other nodes reach it on.
type Config struct {
	Self   string
	Peers  []string // all members, including Self, sorted
	VNodes int
}

// ParseConfig validates self and a comma-separated peer list. An empty list
// means a one-node cluster.
func ParseConfig(self, peers string, vnodes int) (Config, error) {
	if err := checkAddr(self); err != nil {
		return Config{}, fmt.Errorf("self: %w", err)
	}
	if vnodes <= 0 {
		return Config{}, fmt.Errorf("vnodes must be positive, got %d", vnodes)
	}
	var list []string
	for _, p := range strings.Split(peers, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		if err := checkAddr(p); err != nil {
			return Config{}, fmt.Errorf("peer %q: %w", p, err)
		}
		if slices.Contains(list, p) {
			return Config{}, fmt.Errorf("peer %q listed twice", p)
		}
		list = append(list, p)
	}
	if len(list) == 0 {
		list = []string{self}
	}
	if !slices.Contains(list, self) {
		return Config{}, fmt.Errorf("self %q is not in the peer list", self)
	}
	slices.Sort(list)
	return Config{Self: self, Peers: list, VNodes: vnodes}, nil
}

// checkAddr requires an explicit host: peers must be able to dial it.
func checkAddr(a string) error {
	host, port, err := net.SplitHostPort(a)
	if err != nil {
		return err
	}
	if host == "" || port == "" {
		return fmt.Errorf("address %q needs host and port", a)
	}
	return nil
}
