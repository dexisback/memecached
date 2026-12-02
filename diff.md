# Differences from upstream memcached

Basis: upstream `memcached/memcached` at 1.6.46 (2026-11-28), read from its README, `doc/` tree and release notes; this repo at `4757519`. This is a record of scope, not a to-do list. Nothing here implies a code change.

`memecached` is built to reproduce the NSDI '13 Facebook Memcache architecture. Upstream is a general-purpose single-node daemon that grows features release by release. Both are correct for their own target; they overlap on the core cache and diverge almost everywhere else.

## 1. Architecture

| | upstream memcached | memecached |
|---|---|---|
| Process model | One multithreaded C daemon per node | Go node plus separate `mcrouter`, `mcsqueal`, `loadgen` binaries |
| Cluster awareness | None. Servers are unaware of each other; clients shard | Router owns the ring, pools, regions and failover |
| Proxy | Built into the daemon since 1.6.23 (optional `--enable-proxy`, Lua routes) | Separate Go `mcrouter` process |
| Database integration | None | `mcsqueal` listens on Postgres `NOTIFY` and invalidates keys |
| Region model | None | Master/replica regions with markers and a delete-retry buffer |

## 2. Protocol

| Capability | upstream | this repo |
|---|---|---|
| Core text commands | get/gets, set/add/replace/append/prepend, delete, incr/decr, cas, touch, stats | Same set, plus `noreply` |
| `flush_all` | Yes, immediate or delayed; `-F` disables it | Not implemented |
| `version`, `verbosity` | Commands | Version only as a `stats` field |
| `gat` / `gats` | Yes (get and touch) | Not implemented |
| `stats` subcommands | items, slabs, sizes, settings, conns, reset, cachedump, detail | empty, `slabs`, `pools` only |
| Meta protocol (`mg`/`ms`/`md`/`ma`/`mn`/`me`) | Yes; the supported path for new clients since binary was deprecated | Not implemented |
| Binary protocol | Complete, kept for compatibility but deprecated | Partial dispatch: get/set/add/replace/delete/incr/decr/touch. `quit`, `flush`, `getq`, `getk`, `noop`, `gat` return unknown command |
| Authentication | SASL (`-S`) and ASCII auth (`-Y`) | None |
| UDP | Supported, disabled by default (`-U 0`) | Node binds TCP and UDP; router uses UDP for reads, TCP for writes |
| Paper extensions | None | `LEASE`/`WAIT` tokens and lease stats from the paper |

## 3. Storage engine

- **Slab growth.** This repo uses the paper's 1.07x geometric growth from 64 B to 1 MiB. Upstream defaults to 1.25x (`-f`) with a different class table.
- **Reassignment.** Both move pages between classes. This repo implements the paper's 20% rule, prefers an idle class as donor, and lets a pinned reader veto the move. Upstream has `slabs reassign` plus a background automover with three aggressiveness modes.
- **LRU.** This repo keeps one LRU per class, skips items with live readers, and evicts under a single allocator lock. Upstream uses a segmented HOT/WARM/COLD LRU with a maintenance thread, an LRU crawler that reclaims expired items asynchronously, and an optional LIFO mode.
- **Leases and TIC.** This repo issues leases on misses and expires them through the 3,600-bucket transient item cache. Upstream has neither; it relies on client-side stampede protection.
- **Extstore.** Upstream can move values to flash with page compaction and, since 1.6.25, tiered storage buckets. This repo is memory-only.
- **Large items.** Upstream supports chunked items beyond the slab page size, tunable with `-I`. This repo caps an item at one 1 MiB slab.
- **CAS.** Both are monotonic and ABA-free. This repo uses one store-wide counter; upstream uses a per-item CAS with `-C` to disable it.

## 4. Distribution and consistency

- **Sharding.** Upstream leaves it to clients. This repo has a consistent-hash ring with wildcard, replicated, app and regional pools, so keys stay put when a node is added or removed.
- **Read path.** This repo batches keys per server, fetches servers in parallel through a DAG, and carries an adaptive sliding window to bound in-flight requests during overload. Upstream serves each multi-get in one pass and leaves concurrency control to clients.
- **Transport fallback.** This repo packs multi-gets into UDP up to a size budget and retries over TCP when a reply is truncated. Upstream just answers whatever arrives on the socket.
- **Failure handling.** This repo has a gutter tier that serves recently evicted values when a backend fetch fails, and a retry buffer with exponential backoff for failed cross-region deletes. Upstream has no server-side failure handling; a dead server is a client problem.
- **Cold start.** This repo can warm a cold cluster from the master region, with a hold-off window after deletes to avoid resurrecting stale values. Upstream has no warmup concept.

## 5. Operations and security

| | upstream | this repo |
|---|---|---|
| TLS | `--enable-tls`, `-Z` | None |
| Transport | TCP, UDP, Unix socket (`-s`) | TCP and UDP only |
| Privileges | `-u`, mlockall (`-k`), seccomp filter (`-o seccomp`) | None; runs as the invoking user |
| Tuning flags | ~60 (`-t`, `-c`, `-m`, `-I`, `-o ...`) | `-addr`, `-port`, `-udp-port`, `-m` |
| Lifecycle | Daemonize (`-d`), pidfile (`-P`), syslog, warm restart via a memory file (`-e`) | Foreground only; no pidfile, syslog or restart support |

## 6. Observability

- Upstream exposes roughly sixty `stats` fields, plus per-item, per-slab, per-connection and settings views, `stats reset`, `stats detail` prefix accounting, a live `watch` stream, and USDT/DTrace probes.
- This repo exposes command counters, hits/misses, evictions, current items/bytes, a `slabs` view and a `pools` view, with router hit/miss counters and a sampled 1-in-1M delete monitor. There are no per-connection stats, no item dump and no tracing hooks.

## 7. Runtime characteristics

- Upstream is C with libevent and a fixed worker-thread pool; each thread owns its hash table and LRU, which keeps cross-thread contention low.
- This repo is Go: one goroutine per connection, one shared hash table with per-bucket locks and per-key striped writes, and a per-class LRU lock. The GC manages item memory, so there is no arena, no `mlock` and no manual slab reuse beyond the free lists.
- Values are immutable once published here; `incr`, `append` and `cas` allocate a replacement chunk instead of editing in place. Upstream edits in place under the item lock.

## 8. Build, test and packaging

- Upstream uses autotools, ships a man page and init scripts, and runs a Perl test suite (`make test`) plus a multi-platform build farm.
- This repo uses Go modules, `go test` including race runs, and a Docker Compose end-to-end suite. There is no man page, no install target and no `LICENSE` file; upstream is BSD-3-Clause.

## 9. Features upstream deliberately does not have

Leases, the transient item cache, the gutter, cross-region markers and retry buffers, and cold-cluster warmup exist because the paper's fleet needed them. Upstream's documented design is the opposite: servers are disconnected, clients own routing and stampede control. Their absence upstream is a design choice, not a backlog item.

## 10. If drop-in compatibility were the goal

The blockers, in order of how often a real client would hit them:

1. `flush_all` is missing entirely.
2. `stats` accepts only three arguments; most monitoring agents ask for `stats settings` or `stats items`.
3. The meta protocol is absent, and the binary protocol cannot serve `getq`, `noop` or `quit`.
4. No TLS or authentication, so it cannot sit behind the same access controls as upstream.

Everything else is an architectural difference that compatibility work would not fix, only paper over.
