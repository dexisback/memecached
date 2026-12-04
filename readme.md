# memecached

`memecached` is a Go implementation of the cache stack described in the 2013 NSDI paper *Scaling Memcache at Facebook*: a Memcached-compatible cache node, a consistent-hashing router with cold-cluster warmup, cross-region invalidation coordinated through PostgreSQL, and a workload generator.

It is not a drop-in replacement for upstream memcached. [`diff.md`](diff.md) maps where the two implementations diverge; [`instructions.md`](instructions.md) is a hands-on walkthrough that drives every feature from a single node up to the full Compose stack.

<img width="552" height="766" alt="memecached high-level architecture" src="https://github.com/user-attachments/assets/130fe441-2167-4534-9fbc-f4925a343e19" />

## Contents

- [What's in the box](#whats-in-the-box)
- [Request paths](#request-paths)
- [Setting up](#setting-up)
- [Configuration](#configuration)
- [Text protocol](#text-protocol)
- [Binary protocol](#binary-protocol)
- [Storage engine](#storage-engine)
- [Routing](#routing)
- [Cross-region consistency](#cross-region-consistency)
- [Observability](#observability)
- [Docker stack](#docker-stack)
- [Tests and CI](#tests-and-ci)
- [Repository layout](#repository-layout)
- [Deliberate gaps](#deliberate-gaps)

## What's in the box

| Component | Binary | Job |
|---|---|---|
| Cache node | `memcached` | Text and binary protocol, slab allocator with per-class LRU, leases, transient item cache, TCP and UDP |
| Router | `mcrouter` | Consistent-hash ring over pools, batched UDP reads and replicated TCP writes, gutter, warmup, cross-region markers |
| Invalidator | `mcsqueal` | `LISTEN cache_invalidate` on PostgreSQL and fans deletes out to every router |
| Workload | `loadgen` | Concurrent get/set/mixed traffic with client-side read-through to PostgreSQL |

Implemented features, in one pass:

- Slab classes from 64 B to 1 MiB at 1.07x growth, carved from 1 MiB pages.
- Adaptive slab reassignment between classes: the paper's 20% rule, idle classes donated first, a pinned reader can veto the move.
- One LRU per class; items pinned by a reader are never evicted underneath it.
- Lazy expiry plus a 3,600-bucket transient item cache that sweeps in the background.
- Leases on single-key misses: a 10-second window, `LEASE <token>` to the winner and `WAIT` to everyone else.
- Lease tokens accepted on storage commands, so a slow client cannot overwrite newer state.
- A store-wide monotonic CAS counter; values are immutable once published to a reader.
- Consistent-hash ring with 150 virtual nodes per server.
- Pools: `wildcard`, `app`, `replicated`, `regional`, plus a `gutter` pool.
- Batched reads: keys grouped by owner, at most 24 keys and 1,400 bytes per datagram, TCP retry, parallel dispatch.
- Adaptive sliding window, 16 in flight by default, bounded to 2–256.
- Gutter: 3-second fallback copies that answer reads when a backend fetch fails.
- Cross-region markers (`rk:<key>`) and per-replica delete buffers with exponential backoff.
- Cold-cluster warmup from the master region for one hour or until the cold hit rate passes 90%.
- PostgreSQL `NOTIFY` invalidation with reconnect, plus the paper's 1-in-1M delete verification.
- Per-pool, per-class and per-node counters exposed through `stats`, `stats slabs` and `stats pools`.

## Request paths

| Path | What happens |
|---|---|
| Single-key read | Router hashes the key, sends it to the owning node. A hit is returned; a miss is answered `END` by the router. Leases stay between a client and one node. |
| Batched read | Router groups keys by owning node, fetches each group in parallel, UDP first and TCP on any error or truncation, then falls back to the regional primary copy for keys the local region missed. |
| Write | Router sends the storage command over TCP to every replica in the pool, expects `STORED` from each, and keeps a gutter copy of a full value. |
| Frontend write | Frontend deletes its own stale copy, writes the authoritative copy in the master region, and the master invalidates the other replicas asynchronously. |
| Master-region write | Marker `rk:<key>` is set, the authoritative copy is updated, deletes go to every replica through retry buffers, and the marker is cleared when the last delete is confirmed. |
| Cold frontend read | Frontend node misses, warmup reads the master region and refills the frontend. A master-region marker makes the frontend distrust and drop its local copy instead. |
| Database write | PostgreSQL trigger fires `pg_notify('cache_invalidate', <row id>)`; `mcsqueal` receives it and deletes that key on both routers. |
| Backend failure | Read answers from the gutter for the keys it still holds; keys it does not have are absent from the reply, and the client reads PostgreSQL and writes the value back. |

## Setting up

Requirements: Go 1.27.1 or newer, `make`, Docker with Compose, and `nc` (netcat).

```bash
go mod download
make build
make unit-test
ls bin/
```

The binaries land in `bin/`. To run one cache node by hand:

```bash
./bin/memcached -addr 127.0.0.1 -port 11211 -udp-port 11211 -m 67108864
```

`-m` is the memory ceiling in bytes. In a second terminal, a helper keeps the rest of the commands short:

```bash
PORT=11211
mc() { printf '%b' "$1" | nc -N 127.0.0.1 "${PORT:-11211}"; }

mc 'set user:1 0 0 5\r\nalice\r\n'
mc 'get user:1\r\n'
```

The number in a storage line is the exact value length, not counting the trailing CRLF. If it does not match, the server waits for the missing bytes and the command appears to hang.

The full stack, with PostgreSQL, six cache nodes, both routers, `mcsqueal` and one `loadgen` run:

```bash
PG_PORT=15432 PG_REPLICA_PORT=15433 make up
docker compose ps
make logs
```

Published endpoints:

| Endpoint | Service |
|---|---|
| `localhost:11211` | `mcrouter` frontend |
| `localhost:11220` | `mcrouter` master |
| `localhost:11212`–`11214` | `memcached-1`–`memcached-3` (frontend region) |
| internal `11215`–`11217` | `memcached-4`–`memcached-6` (master region) |
| `localhost:5432` (or `PG_PORT`) | PostgreSQL primary |
| `localhost:5433` (or `PG_REPLICA_PORT`) | spare PostgreSQL container |

Shut it down with:

```bash
make down
```

`make down` is `docker compose down -v`, so the database volume goes too and `init.sql` re-seeds `user:1`–`user:3` on the next start. `make clean` removes `bin/`.

## Configuration

Every binary takes flags only; there is no config file beyond `topology.json`.

`memcached`:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `0.0.0.0` | bind address |
| `-port` | `11211` | TCP port |
| `-udp-port` | `11211` | UDP port |
| `-m` | `67108864` | memory ceiling in bytes; below 1 KiB is rejected at startup |

`mcrouter`:

| Flag | Default | Meaning |
|---|---|---|
| `-config` | `topology.json` | topology file |
| `-port` | `11211` | port to listen on, all interfaces |
| `-role` | `frontend` | `frontend` serves clients; `master` serves the authoritative region |
| `-window-size` | `16` | initial in-flight limit per router; values ≤ 0 fall back to 16 |

`mcsqueal`:

| Flag | Default | Meaning |
|---|---|---|
| `-db` | `postgres://postgres:postgres@localhost:5432/postgres` | PostgreSQL DSN |
| `-routers` | `127.0.0.1:11211` | comma-separated router addresses to invalidate through |
| `-pool` | `wildcard` | pool name to delete from |

`loadgen`:

| Flag | Default | Meaning |
|---|---|---|
| `-addr` | `127.0.0.1:11211` | router or node address |
| `-n` | `10000` | operations |
| `-c` | `50` | concurrent workers |
| `-mode` | `mixed` | `get`, `set` or `mixed` |
| `-keys` | `1000` | key space (`key:0` … `key:N-1`) |
| `-db` | `postgres://postgres:postgres@127.0.0.1:5432/memcache` | DSN used to fill get misses |

`topology.json` has two optional layers:

```json
{
  "servers": [
    {"addr": "memcached-1", "tcpPort": 11212, "udpPort": 11212}
  ],
  "regions": [
    {"name": "frontend", "servers": []},
    {"name": "master", "servers": []}
  ]
}
```

`servers` is used as a single `local` region when `regions` is absent. With regions, the first is the frontend and the second is the master; `-role master` makes the process serve the second one. Region construction also installs the pool set used by the router: `wildcard`, `app`, `replicated` with two copies, `regional` and `gutter` over roughly 1% of the servers (at least one). The topology is read once at startup.

## Text protocol

The node speaks the Memcached text protocol on TCP and UDP, and detects the binary protocol by its first magic byte.

| Command | Request | Replies |
|---|---|---|
| `get` | `get <key> [<key> ...]` | one `VALUE <key> <flags> <bytes>` plus data per hit, then `END`; a single-key miss returns `LEASE <token>` or `WAIT` |
| `gets` | `gets <key> [<key> ...]` | same as `get`, with the CAS token appended to each `VALUE` line |
| `set` | `set <key> <flags> <exp> <bytes> [<lease>]` | `STORED`, or `SERVER_ERROR <reason>` |
| `add` | `add <key> <flags> <exp> <bytes> [<lease>]` | `STORED` or `NOT_STORED` when the key exists |
| `replace` | `replace <key> <flags> <exp> <bytes> [<lease>]` | `STORED` or `NOT_STORED` when the key is missing |
| `append` | `append <key> <flags> <exp> <bytes>` | `STORED` or `NOT_STORED` when the key is missing |
| `prepend` | `prepend <key> <flags> <exp> <bytes>` | same as `append` |
| `delete` | `delete <key> [0]` | `DELETED`, always |
| `incr` | `incr <key> <delta>` | the new number, `NOT_FOUND`, or `CLIENT_ERROR cannot increment or decrement non-numeric value` |
| `decr` | `decr <key> <delta>` | as `incr`; the result floors at zero |
| `cas` | `cas <key> <flags> <exp> <token> <bytes>` | `STORED`, `EXISTS` on a stale token, `NOT_FOUND` on a missing key |
| `touch` | `touch <key> <exp>` | `TOUCHED` or `NOT_FOUND` |
| `stats` | `stats`, `stats slabs`, `stats pools` | `STAT <name> <value>` lines and `END`; any other argument returns `CLIENT_ERROR bad command line` |

Protocol details worth knowing:

- A trailing `noreply` on storage, delete, incr/decr, cas and touch suppresses the response.
- Command names are case-insensitive; consecutive spaces are ignored; a command line is capped at 4 KiB.
- `exp` is relative seconds up to 30 days, an absolute Unix timestamp above that, and `0` means never.
- Values are copied out of the request buffer before parsing continues, so payloads containing `\r\n` are safe.
- An unrecognised command answers `ERROR` and closes the connection. That includes `quit`, `flush_all`, `version`, `gat` and the meta protocol.
- This implementation's `cas` takes the token before the byte count (`cas <key> <flags> <exp> <token> <bytes>`). Stock memcached expects the byte count first and would be rejected here.
- `cas` changes only the value and the CAS token; the item's flags and expiry are kept.
- A batch get never leases: keys that miss are simply left out of the reply, because one reply cannot carry a lease per missing key.

Through `mcrouter` the same text protocol is served with a few differences:

| Command | Through the router |
|---|---|
| `get` miss | `END`; no lease is exposed |
| `gets` | `VALUE` line with CAS `0` |
| `cas` | cannot succeed; the token it saw was `0` |
| `set` / `add` / `replace` / `append` / `prepend` | applied to the master region's authoritative copy, then invalidated elsewhere; failures become `SERVER_ERROR <reason>` |
| `delete` | `DELETED` |
| `stats` | numeric backend fields summed |
| `stats slabs`, `stats pools`, `version`, `flush_all` | treated as a pool name or rejected, so `END` or `ERROR` |

## Binary protocol

A connection that starts with `0x80` switches to the binary protocol. Packets are a fixed 24-byte header, then extras, key and value:

| Header field | Size |
|---|---|
| magic | 1 byte (`0x80` request, `0x81` response) |
| opcode | 1 byte |
| key length | 2 bytes |
| extras length | 1 byte |
| data type | 1 byte |
| vbucket | 2 bytes, ignored |
| total body length | 4 bytes |
| opaque | 4 bytes, echoed back |
| CAS | 8 bytes |

Supported opcodes:

| Opcode | Command | Body |
|---|---|---|
| `0x00` | get | key |
| `0x01` | set | 8-byte flags + expiry extras, key, value |
| `0x02` | add | as `set` |
| `0x03` | replace | as `set` |
| `0x04` | delete | key |
| `0x05` | increment | 20-byte extras (delta, initial, expiry), key |
| `0x06` | decrement | as `increment` |
| `0x0e` | append | key, value |
| `0x0f` | prepend | key, value |
| `0x1c` | touch | 4-byte expiry extras, key |

Statuses:

| Status | Meaning |
|---|---|
| `0x00` | success |
| `0x01` | key not found |
| `0x02` | key exists |
| `0x04` | invalid arguments |
| `0x06` | non-numeric value for incr/decr |
| `0x81` | unknown command |
| `0x82` | out of memory |

A `get` hit returns the value, the item's flags as 4 bytes of extras, and the CAS token in the header. Responses never echo the key. Unrecognised opcodes (including `quit`, `flush`, `getq`, `noop` and `gat`) return `0x81` and leave the connection open, so a client should not assume the socket was closed.

## Storage engine

**Items.** An item holds a key, flags, an immutable value chunk, a CAS token, a reader reference count and an absolute expiry. Readers that copy a value hold a reference; a mutation publishes a fresh chunk and retires the old one, and the retired chunk goes back to the allocator when the last reader releases it. That is why a reader never observes a half-written value and why `incr`, `append` and `cas` allocate instead of editing in place.

**Slabs.** Memory is 1 MiB pages carved into class-sized chunks. The class table starts at 64 B, grows by 1.07x, is rounded up to a multiple of 8, and stops at 1 MiB; a value that needs a larger class is refused. For example 4,096-byte values land in a 4,352-byte class, 240 chunks per page.

**Allocation order.** A `set` takes a chunk from the class free list, then carves the current slab, then claims a new page if the memory ceiling allows. If it cannot, it steals a page from another class; if that also fails, it evicts the coldest item from its own class; if nothing is evictable it answers out of memory.

**Slab reassignment.** A needy class looks for a donor. A class holding nothing wins immediately, otherwise the donor must be one whose average item is at least 20% colder than the item the needy class would evict next. The coldest page is moved and re-carved at the new chunk size; the items that lived on it are evicted through the store's hook, and one pinned reader vetoes the whole move. Chunks freed after their page moved are ignored, because that memory now belongs to a different class.

**LRU and eviction.** Each class keeps its own LRU, most recently used at the front. A `get` or `set` touches the item; eviction walks from the cold end and skips items with live readers.

**Expiry.** Reads expire lazily: an expired item is released and deleted on lookup. In the background a transient item cache keeps 3,600 one-second buckets and sweeps them on a one-second tick, fast-forwarding if the process was paused. `curr_items` therefore does not count values whose expiry has passed.

**Leases.** A `get` miss issues a token valid for 10 seconds; a second reader of the same key gets `WAIT` until the lease is validated or expires. A storage command that carries a token validates it, and a delete invalidates it, which is how a slow client is stopped from resurrecting deleted state. Sweeping happens on the same one-second tick.

**CAS.** Tokens come from one store-wide atomic counter, so a stale `gets` token can never match a rebuilt item. A mismatch answers `EXISTS`.

**Deletes.** A node-level `delete` always reports `DELETED`, even for a key that was not there. It invalidates any lease, decrements the counters and frees the chunk once the last reader releases it. Recently deleted keys are remembered for 10 seconds (capped at 4,096 entries) for the warmup hold-off.

**Hash table.** FNV-1a over the key, 1,024 buckets to start, a read-write lock per bucket, and a doubling rehash when the load factor passes 0.75. Writes that read then rewrite a value (`set`, `incr`, `decr`, `cas`, `append`, `prepend`, `delete`) also take a per-key striped lock, so one key has a single writer.

## Routing

**Ring and pools.** Each server gets 150 virtual nodes hashed from its address; a key takes the first position clockwise, wrapping at the end. Adding or removing a server only moves the keys on its neighbouring arcs.

| Pool | Owner selection | Replicas |
|---|---|---|
| `wildcard` | ring | one |
| `app` | ring | one |
| `replicated` | ring, then the client IP picks one of the copies | two distinct servers |
| `regional` | ring over the local region, with the master-region copy as fallback | one |
| `gutter` | ring over about 1% of the nodes | one |

**Reads.** The router validates the key, groups keys by owning server, and runs one task per group in parallel. Each task takes a sliding-window slot, then fetches the group. With a UDP port, the group is split into requests that keep the datagram under the Ethernet MTU (at most 24 keys, request under 1,400 bytes); a truncated reply or any error re-reads that split over TCP. A regional pool then retries missing keys against the primary region.

**Writes.** Storage, counter, touch and delete commands go over TCP to every replica for the key, not just one. A write is attempted on all replicas and the first error is returned, so a partial write is possible when a replica fails mid-fan-out. A successful `set`, `add`, `replace` or `cas` also stores the value in the router's gutter.

**Deletes through the router** are broadcast to all replicas and accept either `DELETED` or `NOT_FOUND` from each. Through a frontend, a delete also removes the copy in the master region, so an invalidation cannot leave stale master data behind for warmup to serve.

**Sliding window.** Every outbound fetch and write fan-out holds a slot. The limit starts at 16, doubles after 100 consecutive successes, and drops by 25% after 3 consecutive failures, bounded to 2–256. Waiting happens on a condition variable, which bounds in-flight work during an incast event instead of letting the router queue without limit.

**Gutter.** Each router keeps an in-process map of recently written values with a 3-second lifetime, swept every 3 seconds. It is read only when a backend fetch fails, so a brief node outage returns a recent value instead of forcing every client to the database; it is not a durability mechanism.

**Router stats.** `stats` asks the local and master-region routers for their backend counters, sums them field by field, sorts the names and answers `STAT <name> <value>` followed by `END`. Summing includes `pid` and `time`, which are meaningless as sums; use it for `cmd_get`, `cmd_set`, `get_hits`, `get_misses`, `curr_items` and `evictions`.

## Cross-region consistency

**Markers.** Before a master-region write, the router stores `rk:<key>` in the master-region cache. A replica-region reader that hits its local copy checks the marker, discards the hit and reads the authoritative copy instead. The marker is cleared only once every replica has confirmed its delete, or immediately if the write itself failed.

**Delete buffers.** Each replica gets its own buffer. A delete is attempted inline first; failures are queued and retried on a 500 ms tick or a nudge from new work, with exponential backoff of 2, 4, 8 … seconds and a limit of 10 tries. A key abandoned after the last try leaves its marker in place: the replica never confirmed the delete, so its copy must keep being distrusted.

**Invalidation producer.** PostgreSQL triggers `pg_notify('cache_invalidate', <row id>)` on every insert, update and delete of `users`. `mcsqueal` connects, runs `LISTEN cache_invalidate`, and deletes each received key on every configured router. It retries the connection every 500 ms until the listener is installed and reconnects if the notification connection drops. Every millionth delete it samples the key back from each router; a key that is still cached is logged as an inconsistency.

**Warmup.** A cold frontend reads its local region first, then the master region, and writes what it finds into the local region. Warmup ends after one hour by default or as soon as the cold hit rate passes 90%. Replica-region readers consult the markers before trusting a cold hit. The warmup write path also refuses to refill a key within 2 seconds of its delete on that node; the router wiring does not pass a store handle, so this hold-off exists and is tested but stays inactive in the Compose stack.

## Observability

`stats` on a node reports:

| Field | Meaning |
|---|---|
| `pid`, `uptime`, `time`, `version` | process identity and clock; version is `memecached-0.1.0` |
| `bytes`, `limit_maxbytes` | memory assigned to slabs, and the configured ceiling |
| `cmd_get`, `cmd_set` | reads issued, writes issued |
| `get_hits`, `get_misses` | read outcomes |
| `evictions`, `curr_items` | items evicted for space, items currently stored |

`stats slabs` lists only classes with items, bytes or evictions, one block per class: `<id>:chunk_size`, `<id>:total_items`, `<id>:mem_requested`, `<id>:evictions`.

`stats pools` dumps every counter group the node's registry holds, as `pool:<name>:hits`, `:misses`, `:sets`, `:deletes`, `:evictions`, `:items`, `:bytes` and `:hit_rate` (four decimals). That includes `pool:global` and one group per slab class (`pool:class:<id>`), so filter the output.

Both routers keep per-pool hit, miss, set and delete counters, and each router logs the pool and node chosen for a key, which is the simplest way to watch sharding. `mcsqueal` logs each invalidation and any invalidation that could not be delivered.

## Docker stack

`docker-compose.yml` starts twelve services:

| Service | Role | Published |
|---|---|---|
| `postgres-master` | primary database, runs `init.sql` | `5432`, overridable with `PG_PORT` |
| `postgres-replica` | spare database container | `5433`, overridable with `PG_REPLICA_PORT` |
| `memcached-1` … `memcached-3` | frontend region | `11212`–`11214`, TCP and UDP |
| `memcached-4` … `memcached-6` | master region | no, reachable on the Compose network |
| `mcrouter-frontend` | routers client traffic | `11211` |
| `mcrouter-master` | writes and serves the master region | `11220` |
| `mcsqueal` | database invalidation | no |
| `loadgen` | one-shot workload, `-n 10000 -c 100 -mode mixed -keys 500` | no |

Cache nodes are healthy when a UDP `get __health__` answers `END`, `LEASE`, `VALUE` or `WAIT`; routers are healthy when their port accepts a TCP connection. Startup is ordered through those health checks, so each router only accepts clients after the nodes it depends on answer.

The Compose `loadgen` command does not pass `-db`, so its default DSN points at `127.0.0.1:5432` inside its own container, where no database is listening; its cache misses are counted as errors. To exercise read-through, pass the right DSN:

```bash
docker compose run --rm loadgen ./loadgen \
  -addr mcrouter-frontend:11211 -n 20000 -c 100 -mode get -keys 500 \
  -db postgres://postgres:postgres@postgres-master:5432/memcache
```

The second PostgreSQL container is part of the topology but no streaming replication is configured, so nothing reads from it.

## Tests and CI

| Target | Runs |
|---|---|
| `make fmt` | `go fmt ./...` |
| `make vet` | `go vet ./...` |
| `make unit-test` | `vet`, then `go test -race -v ./internal/...` |
| `make e2e` | `go test -v ./test/e2e/...` |
| `make test` | unit tests and E2E |
| `make build` | all four binaries into `bin/` |

Unit coverage sits next to the code: text parser and binary codec, connection dispatch, store and slab behaviour, slab reassignment, LRU eviction and pinning, CAS tokens, delete bookkeeping, router batching, replicated pools, regional fallback and gutter, warmup and its hold-off.

The end-to-end tests:

- `TestSingleNodeConcurrentTextProtocol` — 10,000 concurrent clients set and get against one node.
- `TestLeaseInvalidatedByDelete` — a delete invalidates an outstanding lease, and the late set is rejected.
- `TestCrossRegionMarkerLifecycle` — marker set, check and clear.
- `TestSlidingWindowIncast` — 100 workers never exceed the window limit.
- `TestMcsquealInvalidatesRouterCache` — writes a PostgreSQL row and waits for `mcsqueal` to remove the cached key. This one skips unless `ROUTER_ADDR` and `POSTGRES_URL` point at a running stack.

Against the live stack, all five run:

```bash
ROUTER_ADDR=localhost:11211 \
POSTGRES_URL='postgres://postgres:postgres@localhost:15432/memcache' \
go test -count=1 -v ./test/e2e/...
```

`.github/workflows/ci.yml` runs three stages on pushes and pull requests to `main`: vet plus race-enabled unit tests, then the Compose integration suite, then a build of all four binaries. The integration stage waits for PostgreSQL to accept connections, for `mcrouter` on `localhost:11211`, and for `mcsqueal` to log that it has installed its `LISTEN`; waiting for the process alone would race the first notification. It tears the cluster down with `down -v` even on failure.

## Repository layout

```
cmd/
  memcached/          cache node entry point (TCP, UDP, expiry ticker)
  mcrouter/           router entry point (topology, warmup, gutter sweep)
  mcsqueal/           invalidation consumer entry point
  loadgen/             workload generator
internal/
  server/              connection handling, dispatch, stats command
  store/               items, hash table, leases, expiry, counters
  store/slab/          class table, allocator, per-class LRU, reassignment
  store/transient/     transient item cache
  protocol/text/       parser and response writer
  protocol/binary/     header, codec and responses
  pool/                wildcard, app, replicated, regional pools and the hash ring
  router/              routing, batching, DAG, sliding window, server map
  crossregion/         markers and delete buffers
  region/              region topology, warmup, mcsqueal
  gutter/              short-lived fallback values
  observability/       counters registry and delete monitor
  db/                  PostgreSQL access for the workload generator
test/e2e/              end-to-end tests
topology.json          region and node layout
init.sql               schema, invalidation trigger, seed rows
Dockerfile             multi-stage build of all four binaries
```

## Deliberate gaps

These are scope decisions, not bugs. They are collected from the other direction in [`diff.md`](diff.md) and verified by hand in [`instructions.md`](instructions.md).

- No `flush_all`, `version` as a command, `gat`/`gats`, meta protocol, SASL, TLS, Unix sockets or daemon mode.
- `stats` accepts only the empty argument, `slabs` and `pools`; `items`, `sizes`, `settings` and `reset` are not implemented.
- The binary protocol covers get/set/add/replace/delete/incr/decr/append/prepend/touch only.
- A node answers `DELETED` for any delete, including a missing key.
- `cas` here takes the token before the byte count, unlike stock memcached.
- Through the router, `gets` returns CAS `0`, so `cas` cannot be used through it; test CAS against a node.
- `server.Config` carries role, pool, window and warmup fields that no `memcached` flag populates; the router has its own configuration.
- The topology is read once at startup, and `ServerMap.Reload` exists but nothing calls it.

---

built with love by amaan/dextertwts/amaanworks <3
