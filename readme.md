# memecached (parody for fb's memcached)

`memecached` is a Go implementation of a Memcached-style distributed cache. It includes a text-protocol cache server, a consistent-hashing router, lease-based miss protection, eviction and expiry handling, PostgreSQL invalidation through `mcsqueal`, and Docker-based multi-node development.

This is not a drop-in replacement for upstream memcached. [`diff.md`](diff.md) maps where the two implementations diverge — architecture, protocol coverage, storage engine, distribution, operations and observability — and records the runtime quirks found while testing this repo end to end.


<img width="552" height="766" alt="image" src="https://github.com/user-attachments/assets/130fe441-2167-4534-9fbc-f4925a343e19" />


## Components

- `memcached` — cache node with the Memcached text protocol.
- `mcrouter` — routes requests across the configured cache nodes.
- `mcsqueal` — listens for PostgreSQL `NOTIFY` events and invalidates cached keys.
- `loadgen` — concurrent workload generator with database read-through on cache misses.

## Requirements

- Go 1.27.1 or newer
- Make
- Docker and Docker Compose

## Run locally

```bash
go mod download
make test
make build
```

The binaries are written to `bin/`.

## Run the Docker cluster

The Compose setup starts PostgreSQL, three cache nodes, `mcrouter`, and `mcsqueal`:

```bash
make docker-build
make up
```

Useful endpoints:

- `mcrouter`: `localhost:11211`
- PostgreSQL: `localhost:5432`
- PostgreSQL replica: `localhost:5433`
- Cache nodes: `localhost:11212`–`localhost:11214`

Stop the cluster and remove its volumes with:

```bash
make down
```

## Test commands

```bash
make vet          # go vet ./...
make unit-test    # race-enabled internal tests
make e2e          # end-to-end tests
make test         # vet, unit tests, and E2E tests
```

The CI workflow in `.github/workflows/ci.yml` runs validation, the Docker integration cluster, E2E tests, and binary builds on pushes and pull requests targeting `main`.

---

built with love by amaan/dextertwts/amaanworks <3
