# Nexus KV

A persistent, distributed key-value store built with Go, Raft consensus, durable `bbolt` (v1.5.1) storage, Labstack Echo HTTP routing, and an embedded web dashboard.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the storage schema, durability model, backup/restore behavior, and request flow.

## Demo

[Watch the Nexus demo video on Vimeo](https://vimeo.com/1224922983?share=copy&fl=sv&fe=ci)

### Option 1: Using `make` (3-node demo + Web UI)

```sh
make cluster-start   # Builds nexus-server and starts 3 nodes on :8001, :8002, :8003 (NEXUS_DEMO=1)
make open-ui         # Opens http://localhost:8001 in your browser
make cluster-status  # Checks role/term/leader of all 3 nodes
make cluster-stop    # Stops the cluster
make cluster-clean   # Stops the cluster and deletes /tmp/nexus_cluster
```

`NEXUS_DEMO=1` enables the dashboard's local `/admin/*` demo controls only for the `/tmp/nexus_cluster` 3-node layout; normal deployments omit `NEXUS_DEMO`.

### Option 2: Manually in 3 terminals

Build the binary and create separate data directories:

```sh
go build -o nexus-server .
mkdir -p data/node1 data/node2 data/node3
```

Start each node in its own terminal (passing `BASE` as the first argument):

```sh
# Terminal 1
PORT=8001 ./nexus-server data/node1/wal.log localhost:8001 localhost:8002,localhost:8003

# Terminal 2
PORT=8002 ./nexus-server data/node2/wal.log localhost:8002 localhost:8001,localhost:8003

# Terminal 3
PORT=8003 ./nexus-server data/node3/wal.log localhost:8003 localhost:8001,localhost:8002
```

Test the cluster with `curl`:

```sh
# Find the leader (look for "writable":true)
curl -s localhost:8001/raft/status
curl -s localhost:8002/raft/status
curl -s localhost:8003/raft/status

# Write to the leader (e.g. if :8001 is leader)
curl -X POST localhost:8001/set -H "Content-Type: application/json" -d '{"key":"name","val":"nexus"}'

# Read from any node (local read from BASE.db; may be stale, not linearizable)
curl "localhost:8002/get?key=name"
```

## Quick Start

```sh
make run
```

`make run` starts a one-voter Raft node on `127.0.0.1:8080` using base path `wal.log` (`wal.log.db`, `wal.log.raft`, and backup `wal.log.db.snap`). It elects itself, commits an initial `NOOP`, and routes all writes through Raft.

```sh
curl -s http://127.0.0.1:8080/raft/status
curl -s -X POST localhost:8080/set -H 'Content-Type: application/json' -d '{"key":"color","val":"blue"}'
curl -s 'localhost:8080/get?key=color'
```

The write returns `ok`, the log index `idx`, and the key and value. The read returns `{"key":"color","val":"blue"}`.

### Deployment manifest

Validate a deployment manifest (a JSON array of node `host:port` addresses) with `nexus-admin`:

```sh
echo '["localhost:8001","localhost:8002","localhost:8003"]' > cluster.json
go run ./cmd/nexus-admin check cluster.json
```

Pass `NEXUS_MEMBERSHIP=cluster.json` to each node so startup verifies its local `NODE_ID` and `PEERS` derive the same `cluster_id`.

Docker Compose is also supported:

```sh
make docker-up
make docker-down
```

## Path Layout

The server CLI argument `BASE` (default `wal.log`) is unchanged:

| Path | Role |
| :--- | :--- |
| `BASE.db` | Authoritative `bbolt` database for applied KV data, metadata watermark, and history digest |
| `BASE.raft` | Raft hard state and log (unchanged format) |
| `BASE.db.snap` | Point-in-time atomic `bbolt` backup written via `Tx.WriteTo` (temp file + rename) |
| `BASE` | Legacy CSV WAL (left untouched after migration) |
| `BASE.snap` | Legacy JSON snapshot (left untouched after migration) |

Startup preflight fails closed on incomplete pairs, orphan backups (`BASE.db.snap` without `BASE.db` and `BASE.raft`), non-regular files, and legacy data without `BASE.db` (requiring explicit offline migration). An empty standalone zero-byte `BASE` with no other files is permitted as a fresh-node exception. Once both `BASE.db` and `BASE.raft` exist, the new pair is authoritative and legacy `BASE` / `BASE.snap` files remain untouched.

## Migration (Legacy to bbolt)

1. **Stop the cluster cleanly** so all voters are offline and no writes are in flight.
2. **Back up existing files** (`BASE`, `BASE.snap`, and `BASE.raft`) for every node.
3. **Migrate each node offline** (`nexus-admin migrate BASE NODE_ID [PEERS]`):

```sh
go run ./cmd/nexus-admin migrate data/node1/wal.log localhost:8001 localhost:8002,localhost:8003
```

`internal.Migrate` validates the retained legacy CSV WAL and optional JSON snapshot against `BASE.raft` (including final-state comparison), preserves the exact applied watermark even when `commitIndex` is ahead, and calls `internal.InstallDatabase` to publish a verified `BASE.db` without overwriting an existing file. Legacy `BASE` and `BASE.snap` remain untouched. Migration cannot prove history that was already compacted into a legacy snapshot.
4. **Restart the cluster** with the same `BASE`, `PORT`, `NODE_ID`, and `PEERS` arguments.

## Export, Import, and Verification

`export` is for **standalone term-zero legacies only** (it rejects `.raft`/`.raft.log` files and non-zero snapshot/entry terms). Use `import` and `verify` against an empty, caught-up writable leader (64 MB JSON file/response limit):

```sh
go run ./cmd/nexus-admin export SOURCE_WAL > dump.json
go run ./cmd/nexus-admin import http://127.0.0.1:8001 dump.json
go run ./cmd/nexus-admin verify http://127.0.0.1:8001 dump.json
```

## Backups, Config, and Restore

- **Manual backup**: `POST /snapshot` on the leader writes a consistent online `bbolt` backup to `BASE.db.snap` via `Tx.WriteTo` (temp file, `fsync`, atomic rename, parent dir `fsync`).
- **Automatic backup**: Each node starts with a 5 min default backup interval. `POST /config/snapshot` is **leader-only**, accepts `{"interval_secs": N}` (`0` disables automatic backups), and is **non-persistent** (resets to 5 min on restart).
- **No compaction or `InstallSnapshot`**: Backups do not compact `BASE.db` or `BASE.raft`, and Raft does not send `InstallSnapshot` RPCs.
- **Rollback vs recovery after elections**: Before restarting a node, restore only a **matching stopped-node** `BASE.db` + `BASE.raft` pair taken together. After cluster elections or new writes, rolling back a node to older files risks lost acknowledged writes, stale terms, or divergent history (rejected by startup digest validation).

## Limits and Read Consistency

- **Limits**: key `1 KB` (`1024` B), value `1 MB`, mutation body `8 MB`, control/vote JSON `64 KB`, Raft `AppendEntries` `8 MB`, `nexus-admin` JSON `64 MB`, `bbolt` lock timeout `1s`.
- **Reads**: `GET /get` and `GET /list` are local `bbolt` MVCC reads with no leader check or read-index barrier—reads may be stale and are **not linearizable**.

## API

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/` | Web dashboard |
| `GET` | `/get?key=<k>` | Local read from `BASE.db` (may be stale) |
| `GET` | `/list` | Local listing of all values from `BASE.db` (may be stale) |
| `POST` | `/set` | Replicated leader write |
| `POST` | `/del` | Replicated leader delete |
| `POST` | `/snapshot` | Write atomic `BASE.db.snap` backup (leader only) |
| `POST` | `/config/snapshot` | Set backup interval (`interval_secs`, `0` disables; leader only, non-persistent) |
| `GET` | `/raft/status` | Raft state and leader |
| `POST` | `/raft/request-vote` | Raft `RequestVote` RPC |
| `POST` | `/raft/append-entries` | Raft `AppendEntries` RPC |
| `GET` | `/healthz` | Health check |
| `GET` | `/readyz` | Readiness check |
| `GET` | `/metrics` | Operational metrics (includes `kv.applied_index`) |

## Where things live

| Area | File(s) |
| :--- | :--- |
| Server entrypoint & preflight | `main.go` |
| Local demo `/admin/*` controls | `demo.go` |
| Admin CLI (`check`, `migrate`, `export`, `import`, `verify`) | `cmd/nexus-admin/main.go` |
| Routes & static asset wiring (Echo) | `internal/routes.go` |
| HTTP handlers (KV, backups, Raft RPCs, health, metrics) | `internal/handlers.go` |
| Middleware (logging, request ID, CORS) | `internal/middleware.go` |
| Strict JSON decoding & UTF-8 / surrogate checks | `internal/json.go` |
| KV service, reads, Raft apply, backup timer | `internal/kv.go` |
| `bbolt` schema, metadata watermark, history digest | `internal/database.go` |
| Atomic `bbolt` backup writer | `internal/snapshot.go` |
| Metrics (`GlobalMetrics`) | `internal/metrics.go` |
| Offline migration & legacy export | `internal/migration.go`, `internal/legacy.go` |
| Raft consensus engine | `internal/raft/` (`node.go`, `election.go`, `replication.go`, `storage.go`, `transport.go`, `membership.go`, `types.go`) |
| Embedded web dashboard | `web/embed.go`, `web/index.html`, `web/app.css`, `web/app.js` |

## Development & Testing

All `*_test.go` files live under `tests/` so production directories contain no test files or symlinks:

| Test package | Production package | Contents |
| :--- | :--- | :--- |
| `tests/server` | `.` (`main`) | `main_test.go` + symlinks to `../../main.go`, `../../demo.go` |
| `tests/admin` | `cmd/nexus-admin` (`main`) | `main_test.go` + symlink to `../../cmd/nexus-admin/main.go` |
| `tests/storage` | `internal` | `*_test.go` + symlinks to `../../internal/*.go` |
| `tests/raft` | `internal/raft` | `raft_test.go` + symlinks to `../../internal/raft/*.go` |

Each `tests/*` directory uses relative symlinks to its corresponding production `.go` files (no copies) so Go tests retain access to unexported identifiers and `go test ./...` runs each suite once without duplicate execution.

```sh
# List all tests and benchmarks
go test -list . ./...

# Run all tests with the race detector
go test -v -race ./...

# Run storage benchmarks
go test -run=^$ -bench=. -benchmem ./tests/storage

# Collect coverage filtered to tests/... to avoid double-counting production source
go test -coverpkg=./tests/... -coverprofile=coverage.out ./tests/...
go tool cover -func=coverage.out
```
