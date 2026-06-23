# Mycelium, end to end

This document explains the whole project: what problem it solves, the ideas it
is built on, how every component works, what happens to a request, what happens
when a node dies or comes back, how it was tested, and what it deliberately does
not do. The [README](../README.md) is the short version; this is the long one.

## Contents

1. [The problem](#1-the-problem)
2. [The big picture](#2-the-big-picture)
3. [Core ideas, one at a time](#3-core-ideas-one-at-a-time)
4. [Components](#4-components)
5. [Life of a request](#5-life-of-a-request)
6. [Life of a failure: killing a node](#6-life-of-a-failure-killing-a-node)
7. [Life of a recovery: the node comes back](#7-life-of-a-recovery-the-node-comes-back)
8. [Consistency model](#8-consistency-model)
9. [Memory cap and eviction](#9-memory-cap-and-eviction)
10. [Tooling: client, load generator, dashboard](#10-tooling-client-load-generator-dashboard)
11. [Running it](#11-running-it)
12. [Testing strategy](#12-testing-strategy)
13. [Results](#13-results)
14. [Trade-offs and limits](#14-trade-offs-and-limits)
15. [How it was built](#15-how-it-was-built)
16. [Questions people ask](#16-questions-people-ask)
17. [Glossary](#17-glossary)

---

## 1. The problem

A single cache server (one Redis, one Memcached) has two hard limits:

- **Capacity.** All data has to fit in one machine's memory.
- **Availability.** If that machine dies, every request fails, and the data is gone.

The fix is to spread the data over several machines. That raises new problems,
and each requirement of this project is one of them:

| Requirement | The problem behind it |
|---|---|
| Independent nodes act as one cache | A client should not need to know where a key lives. |
| Consistent hashing | `hash(key) % N` moves almost every key when N changes. |
| Every key on at least 2 nodes | One copy means one failure loses data. |
| Automatic failure detection (SWIM gossip) | Nodes must agree who is dead without a central coordinator. |
| Rebalance with zero downtime | When membership changes, data has to move while requests keep working. |
| TTL consistent across replicas | Two copies of a key must expire at the same moment. |
| Kill a random node under load: zero failed requests, at most one retry | The acceptance test: all of the above working together, live. |
| Stretch: LRU/LFU eviction, quorum mode | Bounded memory, and a stronger consistency option. |

Mycelium is a small Redis-Cluster-style cache, written from scratch in Go, that
meets all of them. The name comes from fungal mycelium: a network with no
centre that routes around damage and regrows.

## 2. The big picture

```
                ┌──────────────── smart client ────────────────┐
                │ CLUSTER NODES → same hash ring → owner first │
                │ on failure: 1 retry on the key's next replica│
                └───────┬──────────────────────────────┬───────┘
                 RESP   │                              │   RESP
         ┌──────────────▼───┐   gRPC bus (+10000)  ┌───▼──────────────┐
         │ node A           │◄────────────────────►│ node B           │ ...
         │  RESP server     │  Get / Apply /       │                  │
         │  coordinator     │  Transfer (stream) / │                  │
         │  store           │  Ping / PingReq      │                  │
         │  ring + SWIM     │                      │                  │
         └──────────────────┘                      └──────────────────┘
```

- **Every node runs the same binary** (`mycelium-node`) and plays every role.
  There is no leader, no config server and no ZooKeeper.
- **Clients speak RESP2**, the Redis wire protocol, so `redis-cli`,
  `redis-benchmark` and Redis client libraries work against any node.
- **Nodes talk to each other over gRPC** on the client port + 10000 (the same
  convention as Redis Cluster's bus). Data operations and failure-detection
  probes share that one channel.
- **Any node can coordinate any key.** The node a client connects to finds the
  key's replicas on the hash ring and talks to them. A smart client simply
  connects to the right node first to save a hop.

Repository map:

```
cmd/mycelium-node    the node binary: flags, wiring, startup order
cmd/mycelium-load    verified load generator (exits non-zero on any failure)
cmd/mycelium-dash    live web dashboard (ring + membership + key counts)
client/              cluster-aware Go client with retry
internal/store       sharded in-memory store: TTL, versions, tombstones, eviction
internal/ring        consistent hash ring with virtual nodes
internal/membership  SWIM failure detector and gossip
internal/server      RESP server, coordinator, rebalancing, hinted handoff, quorum
internal/rpc         gRPC node bus (proto in proto/mycelium/v1/node.proto)
internal/resp        RESP2 parser and writers
internal/cluster     -addr / -peers parsing, bus address rule
internal/loadgen     the workload logic behind mycelium-load
test/                end-to-end tests that start and kill real node processes
scripts/chaos.sh     Docker chaos demo
```

## 3. Core ideas, one at a time

### 3.1 Consistent hashing

With `node = hash(key) % N`, going from 5 to 6 nodes changes the answer for
about 5/6 of all keys. Every one of those keys would have to move, which is a
storm of traffic at the worst possible moment.

A **hash ring** fixes that. Picture the 64-bit hash space as a circle. Each
node is hashed onto the circle; each key is hashed onto it too and belongs to
the first node clockwise. Adding a node only takes over the arc just before it,
so only those keys move: about 1/N of them.

One point per node gives very uneven arcs, so each node is placed at **128
points (virtual nodes)**, `hash("node#0")` … `hash("node#127")`. Many small arcs
average out to an even share.

Two details matter in `internal/ring`:

- **The hash.** FNV-1a alone clusters similar inputs like `node#1`, `node#2`, so
  its output goes through the murmur3 finalizer (three xor-shift-multiply
  rounds), which spreads those bits out.
- **Determinism.** `ring.New` sorts and de-duplicates the node list and breaks
  hash ties by name, so any two nodes that know the same members build exactly
  the same ring. That is what lets every node, and the client, compute the same
  owner without asking anyone.

**Replicas** come from the same ring: `Replicas(key, n)` walks clockwise from
the key and collects the first `n` *distinct* nodes. The first is the owner.

Measured: adding a 6th node to 5 moves **13.6 %** of keys, all to the new node.
Modulo hashing would move **83.2 %**. With 128 vnodes every node holds within
±10 % of an even share.

### 3.2 Replication

Every key is stored on its owner plus the next `-replicas − 1` nodes
(default 2 copies in total). A write is sent to all replicas **in parallel**; a
read can be answered by any of them. Losing one node never loses a key,
because its other copy is on a different node.

### 3.3 Versions and last-write-wins

Copies can disagree: a replica was briefly down, writes arrived out of order,
two clients wrote the same key through different nodes. Every node must pick the
same winner without talking to the others. So every write carries a
**version**, and a replica only accepts an entry that is *newer* than what it
holds (`store.Newer`):

1. Higher version wins. The version is the coordinator's wall clock in
   nanoseconds, forced to be strictly increasing on that node.
2. On a tie (two nodes' clocks can produce the same number, and Windows clocks
   are coarse), fall back to content: a tombstone beats a value, then a later
   expiry wins, then the larger value bytes win. The result is arbitrary but
   identical everywhere, which is all convergence needs.

Because the rule is a pure comparison, applying the same set of writes in any
order on any replica ends in the same state. Duplicated writes are harmless.
That property is used everywhere: retries, rebalancing, hinted handoff and read
repair all just "send the entry again".

### 3.4 Tombstones

If `DEL` simply removed a key, a delayed older `SET` arriving afterwards would
bring it back to life. Instead, a delete is stored as a **tombstone**, an entry
with `Deleted: true` and its own version. It outranks older writes like any
value. Tombstones and expired entries are kept for a **30 s grace period** and
then swept to free memory.

### 3.5 Absolute TTLs

`SET k v EX 10` is turned into "expires at unix-ms 1718…123" **once, by the
coordinator**. That absolute deadline is what gets replicated, stored,
transferred during rebalance and repaired. No replica ever recomputes "10
seconds from now", so every copy expires at the same instant no matter when it
received the write. (The remaining caveat is clock skew between machines; see
[§14](#14-trade-offs-and-limits).)

### 3.6 SWIM failure detection

Heartbeating everyone to everyone costs O(N²) messages. SWIM (Scalable
Weakly-consistent Infection-style Membership) costs O(N):

- **Probe.** Every 200 ms each node pings one peer, round-robin over a shuffled
  list, so every peer gets probed within one round.
- **Indirect probe.** If the ping fails, the node asks K = 2 other peers to ping
  the target on its behalf (`PingReq`). One broken network link should not get a
  healthy node declared dead.
- **Suspicion.** If nobody reaches the target it becomes **suspect**. A suspect
  that does not refute within 1 s becomes **dead**.
- **Gossip.** Every ping and every reply carries the sender's whole member list.
  News spreads like an infection: within a few probe rounds everyone knows.
- **Incarnations.** Conflicting claims ("B is alive" vs "B is suspect") are
  ordered by B's incarnation number. Only B raises its own incarnation, to
  refute a suspicion about itself. At equal incarnation, dead > suspect > alive.
  A node starts with its boot time in ms as its incarnation, so a **restarted
  node automatically outranks the "dead" entry it left behind**.

Suspects stay on the ring (they might be fine, and removing them early causes
churn). Only dead nodes are removed.

### 3.7 Rebalancing

When the set of live nodes changes, some keys get new replicas. Mycelium uses
**one mechanism for both joins and deaths**. On every ring change each node
walks its own keys and, for each key:

- If it is still a replica: push the entry to any node that is a replica under
  the new ring but was not under the old one.
- If it is no longer a replica: push the entry to all its new replicas, and
  once that succeeds, drop it locally.

A join means the newcomer becomes a new replica of some keys, and the current
holders push those keys to it. A death means the next node clockwise becomes a
new replica of the dead node's keys, and the survivors push them there,
restoring the copy count. Every holder pushes, so a key arrives even if one
holder fails, and LWW makes the duplicates harmless.

### 3.8 The handoff window

Rebalancing takes time, and nodes learn about a ring change at slightly
different moments. Right after a change, a key's new owner may not have it yet.
So for **10 s after any ring change** (`-handoff-window`), a read:

- does not trust the owner's answer on its own, and
- also asks the replicas under the *previous* ring.

A node that has just started has no previous ring, but it does know it missed
whatever happened while it was down, when its keys lived on the ring *without
it*. So it uses "the current ring minus myself" as its previous ring.

### 3.9 Hinted handoff

Some outages are too short for SWIM to notice: a GC pause, a dropped
connection, a container restarting in under a second. The ring never changes,
so rebalancing never runs, but a replica still missed some writes. The
coordinator keeps each missed write as a **hint** (newest entry per key, capped
at 100,000 per node) and replays the hints every 500 ms until the replica takes
them. Hints for keys the node no longer replicates are dropped, since
rebalancing owns those.

### 3.10 Read repair

Whenever a read gathers several answers and some replicas returned an older
copy or nothing, the coordinator writes the newest copy back to them in the
background. Every read nudges the cluster towards agreement.

### 3.11 Orphan cleanup

A few races leave a node holding a key it does not replicate: a node with a
stale ring writes to an old replica just after that replica handed off, or a
handoff drop loses a race with a newer write. Every 5 s (`-cleanup-interval`)
each node runs `rebalance(ring, ring)`: the same function, current ring against
itself. That pushes such orphans to their real replicas and drops them. No
special code path was needed.

## 4. Components

### 4.1 Store (`internal/store`)

The local key/value map on each node.

- **64 shards**, each a `map[string]*item` behind its own `RWMutex`, picked by
  FNV-1a of the key. Writers on different keys rarely contend.
- **Entry** = `{Val, ExpireAt (absolute ms), Version, Deleted}`. This exact
  struct is what travels between nodes.
- `Apply(k, e)` stores `e` only if `Newer(e, current)`. It returns whether it
  applied and whether a live value was there before (that is how `DEL` counts).
- `Raw(k)` returns whatever is stored, tombstones included. Coordinators need to
  see tombstones so a delete can win a read. It copies the entry under the lock
  and counts as an access for eviction.
- `Range` copies each shard under its lock and calls back unlocked, so
  rebalancing can iterate while writes continue.
- `Drop(k, version)` deletes only if the key still holds that version, so a
  handoff never throws away a write that arrived after the scan.
- A sweeper (every `-sweep`, default 1 s) purges entries dead for more than the
  grace period.
- Memory accounting and LRU/LFU eviction: see [§9](#9-memory-cap-and-eviction).

### 4.2 Ring (`internal/ring`)

Immutable. Membership changes build a new ring, which is swapped in atomically,
so requests in flight finish on the ring they started with. API: `New`,
`Owner`, `Replicas`, `Nodes`, `Arcs` (the dashboard draws these), `Hash`.

### 4.3 Membership (`internal/membership`)

The SWIM implementation from [§3.6](#36-swim-failure-detection). It is
transport-agnostic (a `Transport` interface with `Ping` and `PingReq`), which is
what lets the unit tests run whole simulated clusters over an in-memory network
with injected partitions. `OnChange(fn)` delivers the sorted set of non-dead
members whenever it changes. Calls are serialized and always carry the latest
state, so a burst of changes cannot deliver an old view last.

### 4.4 RPC bus (`internal/rpc`, `proto/mycelium/v1/node.proto`)

| RPC | Used for |
|---|---|
| `Get(key)` | a coordinator reading a replica's raw entry |
| `Apply(key, entry)` | a coordinator writing to a replica |
| `Transfer(stream entries)` | rebalancing and hint replay, batched as a client stream |
| `Ping(gossip)` | SWIM probe; both directions carry the member list |
| `PingReq(target, gossip)` | SWIM indirect probe |

The code is generated with `buf generate`. Each peer gets one long-lived gRPC
connection. gRPC's default reconnect backoff (up to 2 minutes) would make a
restarted peer look dead for far too long, so it is tightened to a 20 ms base
and a 200 ms maximum. Every call has a timeout (`-peer-timeout`, 500 ms).

### 4.5 Server and coordinator (`internal/server`)

- `server.go`: the RESP command loop (with pipelining: replies are flushed once
  the input buffer runs dry) and the coordinator logic, `read`, `write`,
  `repair`, version generation and quorum checks.
- `rebalance.go`: `SetMembers` (build ring, swap, rebalance in the background),
  the handoff window, and `rebalance` with up to 8 retries and backoff. Retries
  stop early if the ring changes again, because the next rebalance starts from
  whatever the node still holds.
- `hints.go`: hinted handoff and the `maintain` loop (hint replay every 500 ms,
  orphan cleanup every 5 s).

Supported commands: `GET`, `SET key val [EX s | PX ms]`, `DEL k…`,
`EXISTS k…`, `TTL`, `PTTL`, `PING [msg]`, `INFO`
(keys/ops/hints/used_bytes/evictions), `CLUSTER NODES` and `COMMAND` (returns an
empty list so `redis-cli` is happy on connect).

### 4.6 RESP (`internal/resp`)

A small RESP2 implementation: it reads commands in both array and inline form
(so you can even `telnet` in), writes simple strings, errors, integers, bulk
strings and nulls, and reads raw replies for the client. Malformed input gets a
protocol error and the connection is closed.

### 4.7 Node startup (`cmd/mycelium-node`)

The order matters:

1. Parse flags. `-addr` is both the client address and the node's id, and must
   appear in `-peers`.
2. Create the store and start the sweeper.
3. **Listen on the bus port first, then the client port.** Once the client port
   accepts connections, the node is fully reachable. Tests rely on this.
4. Create the SWIM list (every seed assumed alive at incarnation 0, so their
   real gossip overrides the placeholders).
5. Create the server with the initial ring. It sets up "ring without me" as the
   previous ring and opens the handoff window.
6. Wire `members.OnChange → srv.SetMembers`.
7. Start the gRPC server, start probing, serve clients.

## 5. Life of a request

### 5.1 `SET user:42 alice EX 60`

```
client ──► node C (coordinator; any node)
            1. version = now_ns (strictly increasing on C)
            2. expireAt = now_ms + 60_000          ← fixed once, here
            3. replicas = ring.Replicas("user:42", 2) → [A, B]
            4. Apply(entry) to A and B in parallel (local call if C is one of them)
            5. A replica that fails gets a hint for later replay
            6. eventual: ≥1 ack → +OK     quorum: ≥⌊N/2⌋+1 acks → +OK
```

A smart client sends the request straight to A, so the coordinator is also a
replica and one network hop disappears.

### 5.2 `GET user:42`

```
node C:
  1. replicas = [A, B]
  2. Ask the owner A.
     Fast path: A answered, has it, it is live, we are NOT in a handoff window,
     and NOT in quorum mode → return it.
  3. Otherwise ask the other replicas in parallel, plus (during a handoff)
     the previous ring's replicas of the key.
  4. Pick the newest copy (store.Newer). Tombstones count, so a delete wins.
  5. All unreachable → error "no replica of the key is reachable"
     (the client treats this as retryable).
     Quorum mode: fewer than a majority of current replicas answered → error.
  6. Repair current replicas that returned older copies or nothing.
  7. Newest copy is live → return the value, else nil.
```

### 5.3 `TTL`, `EXISTS`, `DEL`

`TTL`/`PTTL` read through the same path and compute the time left from the
absolute deadline (TTL rounds up like Redis, `-2` missing, `-1` no expiry).
`EXISTS` is a read per key. `DEL` writes a tombstone per key and counts the
replicas that held a live value.

## 6. Life of a failure: killing a node

Five nodes, 2 replicas, defaults, verified load running. `node3` gets `SIGKILL`.

| Time | What happens |
|---|---|
| t = 0 | node3 dies. Its sockets close (locally the OS refuses connections at once; in Docker a dead container can be silent, so calls time out after 1 s). |
| t = 0+ | **Client requests aimed at node3 fail and are retried once** on the key's next replica. That node coordinates: it asks node3 (fails), asks the other replica, finds the key and answers. Writes succeed because one replica acks; node3's missed writes become hints. **No request fails.** |
| ≈ 0.2–1 s | Some node's probe of node3 fails, its indirect probes via 2 helpers fail too, and node3 becomes **suspect**. That spreads by gossip. |
| ≈ 1–2 s | node3 has not refuted, so it is declared **dead**. Gossip spreads it to everyone within a few rounds. |
| on "dead" | Each node's `OnChange` fires: a new ring without node3 is swapped in and the previous ring is kept for the handoff window. The client sees node3 as dead in `CLUSTER NODES` (refresh every 1 s, or immediately after any retry) and stops routing to it. |
| + ~0.75 s | **Rebalance**: for each key node3 held, the surviving copy's holder pushes it to the next node clockwise, which is now a replica. Every key is back to **2 copies**. |
| + 10 s | The handoff window closes; reads go back to the owner fast path. |

The client's single retry absorbs the gap between "node3 died" and "everyone
knows node3 died". The coordinator's tolerance of down replicas absorbs the
rest.

## 7. Life of a recovery: the node comes back

node3 restarts with an **empty store**.

1. It boots with incarnation = its boot time in ms, which is higher than the
   incarnation recorded in its "dead" entry. Its first pings carry
   `node3 alive inc=<new>`, which overrides "dead" everywhere.
2. node3 itself starts with prevRing = "ring without node3" and an open handoff
   window. Any read it coordinates also asks the nodes that held its keys while
   it was away, so **it never serves a false miss** while it is empty.
3. Every other node sees node3 alive again, rebuilds the ring with it and
   rebalances. node3 is a new replica for its old share, so the current holders
   **stream that share to it** via `Transfer`. Nodes that are no longer replicas
   of some keys (the ones that took over temporarily) push them and **drop
   them**, after the transfer succeeds and only if the version is unchanged.
4. If node3 is not quite accepting connections yet, transfers retry with
   backoff (up to 8 attempts). Measured: node3 holds exactly its share again
   about 0.8 s after rejoining, and the temporary copies are gone.

## 8. Consistency model

Mycelium is an **AP system by default** (in CAP terms) with an optional
**quorum mode**.

### Eventual (default)

- **Write:** succeeds once **any one** replica stores it. Others get it through
  the parallel write, a hint or read repair.
- **Read:** the owner if it is healthy, otherwise the newest copy among the
  replicas.
- **Guarantee:** the cache stays available as long as at least one copy of a
  key is reachable. All replicas converge to the same value (LWW).
- **Window:** if a write landed on only one replica (the other was blipping)
  and that one replica dies before the hint is replayed (~0.5 s), the write is
  lost. That is the price of availability.

### Quorum (`-consistency quorum`, use with `-replicas 3`)

- **W = R = ⌊N/2⌋ + 1**, so W + R > N: every read set overlaps every
  successful write set, and a read sees the latest acknowledged write.
- The fast path is disabled: reads always gather a majority.
- **N is the configured replica count, not the current ring.** Otherwise, as
  nodes died, the quorum would shrink until a lone survivor accepted writes on
  its own, which is exactly the split-brain quorum is meant to prevent.
- A write that misses quorum returns an error but is not rolled back on the
  replicas that stored it (as in Dynamo). LWW still converges them.
- Measured: N = 3, one node killed under load → 0 errors, 0 stale reads. Kill a
  majority and writes are refused instead of silently diverging.

It is not linearizable (there is no consensus protocol and versions come from
wall clocks); that would need Raft or Paxos per shard, which is out of scope for
a cache.

## 9. Memory cap and eviction

`-max-memory-mb` sets an approximate cap per node; `-eviction` picks `lru`
(default), `lfu` or `none`.

- **Accounting.** Each entry costs `len(key) + len(value) + 64` bytes; the 64
  approximates map slot and struct overhead. A running total is kept atomically.
- **Sampled eviction, like Redis.** A true LRU needs a global linked list that
  every read must lock, which would serialize the whole store. Instead, when a
  write pushes the store over the cap, it samples **10 keys from random
  shards** and evicts the worst, repeating until it fits:
  1. dead entries (expired or tombstones) first,
  2. LFU: lowest access frequency,
  3. LRU, or an LFU tie: oldest last access.
- **LFU decay.** The frequency counter halves for every idle minute, so a key
  that was hot yesterday does not live forever.
- Access stats are atomics updated under the shard's *read* lock, so reads stay
  cheap.

Measured: 1 MB cap per node with about 5× that much data written, every node
stays ≤ 1,024 KB, and the hot set (50 keys read constantly) survived **50/50**
through about 4,500 evictions.

Each replica evicts on its own, so under memory pressure a key can be evicted on
one replica and kept on the other. That is acceptable for a cache: a read still
finds the surviving copy, and repair rewrites it.

## 10. Tooling: client, load generator, dashboard

### Smart client (`client/`)

- On start, and every second, it reads `CLUSTER NODES` from any reachable node
  and builds **the same ring** the nodes use (same hash, same vnodes).
- Each request goes **straight to the key's owner**.
- On a network failure or a "no replica reachable" reply it **retries on the
  key's next replica** (`Options.Retries`, 1 for the acceptance test) and
  refreshes topology in the background. Since any node can coordinate any key,
  the retry needs no redirect (unlike Redis Cluster's `MOVED`).
- Real errors (syntax, wrong arguments) are never retried.
- Pooled connections per node, a 1 s timeout per request, and a retry counter
  for reporting.

### Load generator (`cmd/mycelium-load`, `internal/loadgen`)

A workload that **checks every answer**:

- Preloads keys, then runs workers for `-duration`. Each worker owns a disjoint
  set of keys and remembers the last value it wrote to each, so it knows exactly
  what a read must return.
- A failed request (after the allowed retries) is an **error**. A read that
  returns anything other than the last acknowledged value is a **stale read**.
- Prints a `t=` progress line every second and a final `SUMMARY` with requests,
  errors, stale reads, retries and latency percentiles, and **exits non-zero if
  errors or stale reads are above zero**.

### Dashboard (`cmd/mycelium-dash`)

Polls every node's `CLUSTER NODES` and `INFO` and serves one embedded HTML page
(plus `/api/state` as JSON):

- the hash ring drawn as an SVG with each node's arcs in its own colour,
- each node's SWIM state (alive / suspect / dead) and incarnation,
- per-node key counts, ops/s and pending hints,
- an event log of state changes.

Kill a node and you can watch `alive → suspect → dead`, the ring redraw and the
key counts climb back. The screenshot in the README was taken exactly that way.

## 11. Running it

### Locally

```bash
go build -o bin/ ./cmd/...
P=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
bin/mycelium-node -addr 127.0.0.1:7001 -peers $P   # one per terminal
bin/mycelium-node -addr 127.0.0.1:7002 -peers $P
bin/mycelium-node -addr 127.0.0.1:7003 -peers $P
bin/mycelium-dash -seeds $P                        # http://localhost:8080
bin/mycelium-load -seeds $P -duration 30s
```

To join a running cluster, start a new node with `-peers` listing a few seeds
plus itself; gossip tells everyone else.

### Docker Compose

```bash
docker compose up -d --build     # node1..node5 (host ports 6381..6385) + dashboard :8080
docker compose run --rm load     # verified workload, 40 s by default
./scripts/chaos.sh               # traffic → SIGKILL a random node → restart → PASS/FAIL
docker compose down
```

`chaos.sh` waits until measured traffic starts (the first `t=` line) before
starting the kill timer, so the kill never lands during the preload. It kills
after `KILL_AFTER` seconds (default 10), keeps the node down for `DOWN_FOR`
seconds (default 10), restarts it empty and fails unless the load generator
exits 0.

### With redis-cli

The nodes speak RESP2, so the real Redis tools work. Without a local install:

```bash
docker run --rm -it --network mycelium_default redis:7 redis-cli -h node1 -p 6380
node1:6380> SET greeting hello EX 60
OK
node1:6380> TTL greeting
(integer) 60
node1:6380> CLUSTER NODES
```

`redis-cli` (one-shot, piped stdin and interactive) and `redis-benchmark` were
both checked against the cluster. `redis-benchmark` prints a harmless warning
because `CONFIG` is not implemented.

`redis-cli` is not cluster-aware for Mycelium (it does not understand this
`CLUSTER NODES` format), but it does not need to be: whichever node it talks to
coordinates the request.

## 12. Testing strategy

There are **99 tests** in three layers. `go test ./...` runs everything in
about a minute; `go test -short ./...` skips the long chaos runs.

**1. Unit tests, with fake clocks and fake networks.**
- Store: LWW in every arrival order, tie-breaks, tombstones beating late
  writes, TTL with a fake clock, sweep and grace period, `Drop` version checks,
  LRU and LFU choosing the right victims, LFU decay.
- Ring: determinism regardless of input order, replica distinctness, the
  13.6 % vs 83.2 % movement measurement, ±10 % spread.
- Membership: whole SWIM clusters over an in-memory transport. Detection, indirect
  probes saving a node behind one broken link, refutation by incarnation, a
  restarted node outranking its dead entry, gossip convergence.
- RESP parsing edge cases, config validation, client topology parsing and retry
  rules, load generator accounting, dashboard state building.

**2. Server tests**: several in-process nodes wired over real gRPC on
localhost. Replication, read repair, hint replay, rebalance after a ring change,
quorum arithmetic.

**3. End-to-end tests (`test/`)**: build the real binaries, start them as
**separate OS processes**, and kill them with `SIGKILL`.
- `node_e2e`: a single node through the RESP protocol.
- `cluster_e2e`: any node serves any key.
- `replication_e2e`: two copies per key; TTL identical on every replica.
- `failover_e2e`: kill the owner; reads and writes keep working; the dead node
  leaves every ring.
- `rebalance_e2e`: re-replication after a death; a node restarted empty gets its
  share back and temporary copies are handed off; adding a node.
- `chaos_e2e`: **the acceptance test**. Verified load through the smart client
  with `Retries: 1`, a random node killed mid-run and restarted, and an
  assertion of 0 errors and 0 stale reads.
- `stretch_e2e`: memory cap respected with the hot set surviving; quorum mode
  under chaos.

The e2e tests reserve their ports up front (a node also needs port + 10000 free)
and wait for gossip to converge before sending traffic. `NODE_LOGS=1` shows the
nodes' own logs when debugging.

Every commit in the history passes `go test ./...`. The race detector could not
run on the development machine (it needs a 64-bit C toolchain), so concurrency
was exercised by the stress and chaos tests instead; `go test -race ./...` on
Linux is a recommended extra check.

## 13. Results

| What | Result |
|---|---|
| **Live kill of a random node under verified load** | **0 failed requests, 0 stale reads** across ~140k–245k requests per run |
| 90 s, 5 nodes, kill and rejoin mid-run | 3.9 M requests, **0 errors** |
| `scripts/chaos.sh` on Docker (5 containers) | 494k requests, **0 errors, 0 stale**, 709 retries |
| Failure detection | dead cluster-wide in ~0.4 s (test timing) / ~2 s (defaults) |
| Re-replication after a death | all keys back to 2 copies in ~0.75 s |
| Restart with an empty store | exact share back, temporary copies handed off, ~0.8 s |
| Add a 6th node | **13.6 %** of keys move (modulo: **83.2 %**) |
| Spread over 5 nodes | each within ±10 % of an even share |
| 1 MB cap, ~5× data written | every node ≤ 1,024 KB, hot set 50/50 survived |
| Quorum, N = 3, one node killed | 0 errors, 0 stale reads |

What the Docker run also showed:
- **Latency spike during detection.** A killed container does not refuse
  connections, so requests to it wait for the client's 1 s timeout before
  retrying. That shows as ~1 s tail latency for the first second or two.
- **Throughput dips during the handoff window**, because reads skip the owner
  fast path and ask several replicas. That is the cost of never serving a stale
  value while data moves.

## 14. Trade-offs and limits

| Choice | Why | Cost | Upgrade path |
|---|---|---|---|
| Wall-clock versions | simple, no coordination | clock skew makes "last write" approximate | hybrid logical clocks |
| Eventual mode acks after 1 replica | available through any single failure | ~0.5 s window where a write lives on one copy | quorum mode, or wait for all live replicas |
| Full member list on every ping | trivial to reason about; fine for tens of nodes | message size grows with N | piggyback only recent changes, as SWIM proper does |
| Orphan cleanup scans every key | reuses `rebalance`, no extra state | O(keys) every 5 s | track out-of-place writes |
| Sampled eviction | no global lock on reads | approximate LRU/LFU | Redis-style eviction pool |
| Tombstone grace 30 s | bounded memory | a write delayed >30 s could resurrect a key | longer grace, or anti-entropy (Merkle trees) |
| Static seed list, no `LEAVE` | simple bootstrapping | a stopped node is detected as dead rather than leaving cleanly | graceful leave message |
| Memory only, no auth/TLS | it is a cache | data does not survive a full-cluster restart; trust the network | AOF/snapshots, `AUTH`, TLS on both ports |
| RESP subset | covers the cache use case | no lists, hashes, `MGET`, `SCAN`, pub/sub | add commands; multi-key ones need cross-node fan-out |

## 15. How it was built

Seven phases, four commits each (plus a final fix), May 1 to June 23, 2026. Each
phase ended with an end-to-end test proving its requirement.

| Phase | Delivered |
|---|---|
| 1. Single node | sharded store with TTL, RESP2 server, node binary |
| 2. Sharding | consistent hash ring with vnodes, gRPC bus, request forwarding |
| 3. Replication | versions and LWW, tombstones, parallel replica writes, read fallback and repair, absolute TTL |
| 4. Failure detection | SWIM probes, indirect probes, suspicion, incarnations, gossip, ring rebuilt on change |
| 5. Rebalancing | streaming transfer, handoff window, hinted handoff, orphan cleanup |
| 6. Chaos | smart client with retry, verified load generator, dashboard, chaos e2e test |
| 7. Stretch & ship | LRU/LFU eviction, quorum mode, Docker Compose, chaos script, README |

Bugs worth knowing about, because each one taught something:

- **gRPC's default reconnect backoff** made a restarted peer look dead for up to
  minutes. Fixed by tightening the backoff.
- **Equal versions** (coarse Windows clocks) made replicas pick different
  winners. Fixed with the content-based tie-break in `Newer`.
- **Transfers were not retried**, so a node that came back slowly left orphans
  behind. Fixed with retries plus the periodic `rebalance(r, r)` cleanup.
- **Stale reads right after a ring change**, from trusting an owner that had
  not received data yet. Fixed by skipping the fast path during the handoff
  window, and with "ring without me" as a restarted node's previous ring.
- **The quorum shrank with the ring**, so a lone survivor took writes. Fixed by
  basing the quorum on the configured replica count.
- **Port clashes in e2e tests**, because a node needs both port and port +
  10000 free. Fixed by reserving both and listening on the bus port first.

## 16. Questions people ask

**Why not just use Redis Cluster?**
The point was to build the mechanisms myself: hashing, replication, failure
detection, rebalancing. Speaking RESP means the result can still be poked with
Redis tools.

**How is this different from Redis Cluster?**
Redis Cluster uses 16,384 fixed hash slots, primary/replica pairs with
asynchronous replication and failover elections, and `MOVED`/`ASK` redirects.
Mycelium uses a consistent hash ring, leaderless replication (any replica takes
writes, as in Dynamo or Cassandra), SWIM membership, and server-side
coordination instead of redirects.

**Why SWIM instead of heartbeats?**
All-to-all heartbeats are O(N²) messages. SWIM is O(N) per period, indirect
probes avoid false positives from one bad link, and the suspicion phase gives a
slow node time to refute.

**What happens in a network partition?**
In eventual mode both sides keep serving the keys they can reach, and LWW
reconciles when the partition heals. In quorum mode the minority side refuses
writes for keys whose majority it cannot reach.

**Why can a request need a retry at all?**
Between a node dying and the client learning about it (up to ~2 s), the client
may still send a request to the dead node. That attempt fails, and the retry on
the next replica succeeds. The requirement allows one retry for exactly this
reason.

**Why does a read during a rebalance never return a stale value?**
During the handoff window a read asks both the new and the previous replicas and
takes the newest version, so it finds the data wherever it currently is.

**Why absolute expiry times?**
Relative TTLs would be re-anchored to each replica's receive time, so copies
written at different moments (a hint replayed later, a rebalance transfer) would
expire at different times.

## 17. Glossary

| Term | Meaning |
|---|---|
| **Coordinator** | the node that received a client request and talks to the key's replicas |
| **Owner** | the first node clockwise from the key on the ring |
| **Replica** | any node holding a copy of a key (the owner included) |
| **Virtual node** | one of a node's 128 points on the ring |
| **LWW** | last-write-wins: replicas keep the entry with the highest version |
| **Tombstone** | a stored record of a delete, so older writes cannot resurrect the key |
| **Incarnation** | a node's own counter that orders claims about its liveness |
| **Suspect** | a node that missed direct and indirect probes and has 1 s to refute |
| **Handoff window** | 10 s after a ring change during which reads also ask previous replicas |
| **Hint** | a write a replica missed, kept by the coordinator for replay |
| **Read repair** | rewriting the newest copy to replicas that answered a read with an older one |
| **Orphan** | a key a node holds but no longer replicates |
| **Quorum** | a majority (⌊N/2⌋ + 1) of the configured replica count |
| **RESP** | REdis Serialization Protocol, the Redis wire format |
