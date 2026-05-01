// Package mycelium is a self-healing distributed cache: sharded with
// consistent hashing, replicated, and able to survive node failure live.
//
// Layout:
//
//	cmd/mycelium-node  node binary
//	internal/store     in-memory key/value store with TTL
//	internal/resp      Redis wire protocol (RESP2)
//	internal/server    client-facing RESP server
//	test               end-to-end tests against real node processes
package mycelium
