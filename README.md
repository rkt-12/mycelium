# Mycelium

A self-healing distributed cache in Go: a small Redis Cluster built from scratch.
Keys are sharded with consistent hashing and replicated. Failed nodes are detected
by SWIM gossip and routed around, and data rebalances itself when nodes leave or
join, all while clients keep getting answers.

![Live ring dashboard right after a node was SIGKILLed](docs/dashboard.jpg)

*The dashboard seconds after `kill -9` on one of five nodes. The node went
`alive → suspect → dead`, the ring was rebuilt without it, and the survivors
re-replicated its keys back to 6,000 entries (3,000 keys × 2 copies).*

**New here?** [docs/MYCELIUM.md](docs/MYCELIUM.md) explains the whole system end to end.

## Results

All numbers come from the tests in this repo, run against real node processes on one machine.

| What | Result |
|---|---|
| **Live kill of a random node under verified load** (the acceptance test) | **0 failed requests, 0 stale reads** across ~140k–245k requests per run; retries absorbed the failure |
| Long run: 90 s, 5 nodes, kill + rejoin mid-run | 3.9 M requests, **0 errors** |
| `scripts/chaos.sh` on Docker Compose (5 containers, `SIGKILL` mid-traffic, restart) | 494k requests, **0 errors, 0 stale reads**, 709 retries |
| Failure detection (SWIM) | node marked dead cluster-wide in ~0.4 s (test timing) / ~2 s (defaults) |
| Re-replication after a death | every key back to 2 copies in ~0.75 s |
| Node restarts with an empty store | gets exactly its share back, temporary copies handed off, in ~0.8 s |
| Adding a 6th node | **13.6 %** of keys move, all to the new node (modulo hashing: **83.2 %**) |
| Key spread over 5 nodes (128 vnodes) | each within ±10 % of an even share |
| Memory cap 1 MB/node, ~5× more data written | every node ≤ 1,024 KB; hot set **50/50** survived ~4.5k LRU evictions |
| Quorum mode, N=3, one node killed under load | 0 errors, 0 stale reads; writes refused once a majority is gone |

## Architecture

```
               ┌──────────────── smart client ────────────────┐
               │ CLUSTER NODES → same hash ring → owner first │
               │ on failure: 1 retry on the key's next replica│
               └───────┬──────────────────────────────┬───────┘
                RESP   │                              │   RESP (any node can coordinate)
        ┌──────────────▼───┐   gRPC bus (+10000)  ┌───▼──────────────┐
        │ node A           │◄────────────────────►│ node B           │ ...
        │  RESP server     │  Get / Apply /       │                  │
        │  coordinator     │  Transfer (stream) / │                  │
        │  store (64 shards│  Ping / PingReq      │                  │
        │   TTL, LWW, LRU) │  (SWIM gossip)       │                  │
        │  ring  +  SWIM   │                      │                  │
        └──────────────────┘                      └──────────────────┘
```

Every node runs the same binary and plays every role:

- **Client protocol:** RESP2, the Redis wire protocol, so standard Redis clients can connect. Supports `GET SET [EX|PX] DEL EXISTS TTL PTTL PING INFO CLUSTER NODES`.
- **Placement:** a consistent hash ring with 128 virtual nodes per member. A key lives on its owner plus the next distinct nodes clockwise (`-replicas`, default 2).
- **Coordination:** whichever node receives a request coordinates it. Writes go to all replicas in parallel; reads go to the owner first, with fallbacks.
- **Node-to-node traffic:** gRPC on the client port + 10000, the same convention as Redis Cluster's bus.
- **Membership:** SWIM with indirect probes, suspicion and incarnation numbers. State spreads by piggybacking on every ping.

## How each requirement is met

| Requirement | How | Proven by |
|---|---|---|
| Independent nodes form one logical cache | Any node coordinates any key; a client can talk to any node | `test/cluster_e2e_test.go` |
| Consistent hashing, minimal reshuffle | `internal/ring`: virtual nodes, FNV-1a + murmur3 finalizer, order-independent | `internal/ring/distribution_test.go` |
| Every key on ≥2 nodes; reads survive primary loss | Parallel replica writes; reads fall back across replicas, highest version wins | `test/replication_e2e_test.go` |
| Automatic failure detection and rerouting | SWIM (`internal/membership`) rebuilds the ring on every change | `test/failover_e2e_test.go` |
| Zero-downtime rebalance on join or return | On a ring change each node streams keys to their new replicas and hands off the rest; reads consult the previous ring during a handoff window | `test/rebalance_e2e_test.go` |
| TTL consistent across replicas | The expiry is fixed once by the coordinator as an **absolute** unix-ms deadline and replicated as is | `TestTTLConsistentAcrossReplicas` |
| Survive a live random kill, ≤1 retry, zero failures | Smart client retries once on the next replica; the coordinator tolerates down replicas | `test/chaos_e2e_test.go` |
| *Stretch:* LRU/LFU eviction | Sampled eviction like Redis (10 samples across shards); LFU counters decay with idle time | `internal/store`, `TestEvictionKeepsNodesUnderCap` |
| *Stretch:* quorum mode | `-consistency quorum`: W = R = ⌊N/2⌋+1, so every read overlaps the last write | `TestQuorumModeUnderChaos` |

## Design decisions

- **Last-write-wins with versions and tombstones.** Every write carries a version, and replicas keep the highest one. If two versions tie, the content decides, so every replica picks the same winner. Deletes are tombstones kept for a grace period, so a delayed old write can't resurrect a key.
- **Absolute expiry.** `SET k v EX 10` becomes "expires at 1718…123 ms" on the coordinator. Replicas never recompute it, so they all expire the key at the same moment.
- **One rebalance mechanism for joins and deaths.** On a ring change, a node pushes each key it holds to any node that just became a replica of that key. A join pulls data in; a death restores the replica count. Running the same function against the *current* ring is the periodic orphan cleanup.
- **Handoff window.** For a while after a ring change, a read that misses also asks the previous ring's replicas, and the owner's copy isn't trusted on its own. A node that restarts treats "the cluster without me" as its previous ring.
- **Hinted handoff** covers outages too short to change the ring: the coordinator keeps the missed write and replays it once the replica answers.
- **Read repair:** any replica that answers a read with an older copy is updated in the background.
- **Availability vs consistency is a flag.** Eventual mode needs any one replica and stays up through anything short of losing every copy. Quorum mode needs a majority of the *configured* replica count, so it never quietly shrinks to a single node.

## Running it

Requires Go 1.26.

```bash
go build -o bin/ ./cmd/...

# three nodes (one per terminal)
P=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
bin/mycelium-node -addr 127.0.0.1:7001 -peers $P
bin/mycelium-node -addr 127.0.0.1:7002 -peers $P
bin/mycelium-node -addr 127.0.0.1:7003 -peers $P

# dashboard at http://localhost:8080
bin/mycelium-dash -seeds $P

# verified load: exits non-zero if any request fails after one retry
bin/mycelium-load -seeds $P -duration 30s

# the nodes speak RESP2, so a Redis client can talk to any of them
redis-cli -p 7001 SET greeting hello EX 60
```

With Docker:

```bash
docker compose up -d --build        # 5 nodes + dashboard on :8080
docker compose run --rm load        # verified workload
./scripts/chaos.sh                  # SIGKILL a random node mid-traffic, restart it, report
```

### Node flags

| Flag | Default | |
|---|---|---|
| `-addr` | `127.0.0.1:6380` | client address and node id; the bus listens on port + 10000 |
| `-peers` | | all members including this node (or some seeds plus this node, to join a running cluster) |
| `-replicas` | 2 | copies of every key |
| `-consistency` | `eventual` | or `quorum` (use with `-replicas 3`) |
| `-max-memory-mb` / `-eviction` | 0 / `lru` | memory cap and policy: `lru`, `lfu`, `none` |
| `-probe-interval` / `-suspect-timeout` | 200 ms / 1 s | SWIM timing |
| `-handoff-window` | 10 s | how long reads consult the previous ring |
| `-hint-interval` / `-cleanup-interval` | 500 ms / 5 s | hint replay and orphan cleanup |

## Tests

```bash
go test ./...          # everything, including real-process chaos tests (~1 min)
go test -short ./...   # skips the long chaos runs
```

There are 99 tests, using fake clocks and in-memory networks for the logic and real
node processes killed with `SIGKILL` for the end-to-end behaviour.

```
cmd/mycelium-node   node binary
cmd/mycelium-load   verified load generator
cmd/mycelium-dash   live dashboard
client/             cluster-aware Go client with configurable retry
internal/store      sharded store: TTL, LWW versions, tombstones, LRU/LFU
internal/ring       consistent hashing with virtual nodes
internal/membership SWIM failure detector and gossip
internal/server     RESP server, coordinator, rebalancing, hints, quorum
internal/rpc        gRPC node bus (proto in proto/)
internal/resp       RESP2 protocol
test/               end-to-end tests against real processes
```

## Limitations and next steps

- **Eventual mode acknowledges a write once one replica has it.** If another replica misses the write during a blip, it catches up through hinted handoff about half a second later. If the only copy's node dies inside that window, the write is lost. Quorum mode closes the window at the cost of availability.
- **Versions are wall-clock based**, so clock skew between nodes makes "last write" approximate. Hybrid logical clocks would fix this.
- **The orphan cleanup scans every key.** That's fine up to millions of keys; beyond that, track out-of-place writes instead.
- **Eviction is sampled**, so it's approximate LRU/LFU (Redis makes the same trade). An eviction pool would sharpen it.
- **Memory only:** no persistence, authentication or TLS.
- **Membership starts from a seed list**, and nodes join through gossip. There is no explicit "leave" command: a stopped node is detected as dead.
