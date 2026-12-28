# Nexus KV

A persistent, distributed key-value store built with Go, **HashiCorp Raft** consensus (`github.com/hashicorp/raft` + `github.com/hashicorp/raft-boltdb/v2`), durable `bbolt` (v1.5.1) storage, Labstack Echo HTTP routing, and an embedded web dashboard.

> The previous custom educational Raft implementation is preserved on the `legacy-custom-raft` Git branch.

## Architecture

Each node runs the same stack:

- **HTTP server**: Echo v4 (`GET /get`, `GET /list`, `POST /set`, `POST /del`, `GET /raft/status`, `POST /snapshot`, `POST /config/snapshot`, `GET /healthz`, `GET /readyz`, `GET /metrics`, embedded dashboard at `/`)
- **Consensus**: HashiCorp Raft over TCP transport with `FileSnapshotStore`
- **Raft log & stable store**: `raft-boltdb/v2` (`raft.db`)
- **KV state machine**: Existing `bbolt` database (`kv.db`, schema v2), rebuilt cleanly on startup from Raft snapshots and committed log replay
- **Serialization**: JSON `Command` (`SET` / `DEL`)

## Quick Start

### Option 1: Single node (`make run`)

```sh
make run
```

Starts a single-node HashiCorp Raft server on HTTP `127.0.0.1:8080` and Raft TCP `127.0.0.1:9080` with data in `./data/node1`.

```sh
curl -s http://127.0.0.1:8080/raft/status
curl -s -X POST http://127.0.0.1:8080/set -H 'Content-Type: application/json' -d '{"key":"name","val":"nauman"}'
curl -s 'http://127.0.0.1:8080/get?key=name'
```

### Option 2: 3-node local demo (`make cluster-start`)

```sh
make cluster-start   # HTTP :8001-:8003, Raft TCP :9001-:9003 (NEXUS_DEMO=1)
make open-ui         # Opens http://localhost:8001
make cluster-status  # Checks roles, terms, leader, and Raft/KV indexes
make cluster-stop    # Stops the demo cluster
make cluster-clean   # Stops and removes /tmp/nexus_cluster
```

### Option 3: Manually in 3 terminals

```sh
go build -o nexus-server .
MEMBERS="node1=127.0.0.1:8001@127.0.0.1:9001,node2=127.0.0.1:8002@127.0.0.1:9002,node3=127.0.0.1:8003@127.0.0.1:9003"

# Terminal 1 (bootstrap once on fresh cluster)
NODE_ID=node1 HTTP_ADDR=127.0.0.1:8001 RAFT_ADDR=127.0.0.1:9001 DATA_DIR=./data/node1 CLUSTER_MEMBERS="$MEMBERS" BOOTSTRAP=true ./nexus-server

# Terminal 2
NODE_ID=node2 HTTP_ADDR=127.0.0.1:8002 RAFT_ADDR=127.0.0.1:9002 DATA_DIR=./data/node2 CLUSTER_MEMBERS="$MEMBERS" BOOTSTRAP=false ./nexus-server

# Terminal 3
NODE_ID=node3 HTTP_ADDR=127.0.0.1:8003 RAFT_ADDR=127.0.0.1:9003 DATA_DIR=./data/node3 CLUSTER_MEMBERS="$MEMBERS" BOOTSTRAP=false ./nexus-server
```

`raft.HasExistingState()` prevents accidental re-bootstrapping on restart.

### Option 4: Docker Compose

```sh
make docker-up
make docker-down
```

## Configuration

| Env var | Default | Description |
| :--- | :--- | :--- |
| `NODE_ID` | `node1` | Stable Raft server ID |
| `HTTP_ADDR` | `127.0.0.1:8080` (or `127.0.0.1:$PORT`) | HTTP API listen address |
| `RAFT_ADDR` | HTTP port + 1000 | Raft TCP transport bind address |
| `ADVERTISE_ADDR` | `RAFT_ADDR` | Raft TCP advertise address |
| `DATA_DIR` | `./data/$NODE_ID` | Per-node data directory |
| `BOOTSTRAP` | `false` (auto `true` for single node) | Bootstrap fresh static cluster |
| `CLUSTER_MEMBERS` | single node | `id=http_addr@raft_addr,...` |
| `NEXUS_MEMBERSHIP` | empty | Path to JSON array of `{"id","http_addr","raft_addr"}` |

## Disk Layout

```text
data/node1/
├── kv.db        # Applied KV data & schema v2 watermark (rebuilt on startup)
├── kv.db.snap   # Optional manual/periodic bbolt backup via Tx.WriteTo
├── raft.db      # HashiCorp Raft log & stable store (raft-boltdb/v2)
└── snapshots/   # HashiCorp Raft FSM snapshots (FileSnapshotStore)
```

## API

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/` | Web dashboard |
| `GET` | `/get?key=<k>` | Local read from `kv.db` (may be stale) |
| `GET` | `/list` | Local listing from `kv.db` (may be stale) |
| `POST` | `/set` | Replicated leader write (`403` with leader HTTP address on followers) |
| `POST` | `/del` | Replicated leader delete |
| `POST` | `/snapshot` | Write atomic `kv.db.snap` backup (leader only) |
| `POST` | `/config/snapshot` | Set backup interval (`interval_secs`, `0` disables; leader only) |
| `GET` | `/raft/status` | Role, term, leader, log/commit/Raft-applied/KV-applied/snapshot indexes, members |
| `GET` | `/healthz` | Health check (`503` on shutdown or fatal storage error) |
| `GET` | `/readyz` | Readiness check |
| `GET` | `/metrics` | Operational metrics including `kv` and `raft` stats |

Custom RPC endpoints (`POST /raft/request-vote` and `POST /raft/append-entries`) have been removed in favor of HashiCorp Raft's TCP transport.

## Offline Migration from Custom Raft

The legacy `.raft` format is incompatible with `raft-boltdb/v2`. Migrate offline:

```sh
# Validate a deployment manifest
go run ./cmd/nexus-admin check cluster.json

# Export standalone legacy WAL (term 0) OR legacy custom-Raft .raft state
go run ./cmd/nexus-admin export SOURCE_WAL > dump.json
go run ./cmd/nexus-admin export-raft SOURCE_BASE > dump.json

# Initialize a fresh HashiCorp Raft cluster, import via leader, verify all nodes
go run ./cmd/nexus-admin import http://127.0.0.1:8001 dump.json
go run ./cmd/nexus-admin verify http://127.0.0.1:8001 dump.json
go run ./cmd/nexus-admin verify http://127.0.0.1:8002 dump.json
go run ./cmd/nexus-admin verify http://127.0.0.1:8003 dump.json
```

## Layout

- `internal/consensus/` — `command.go`, `config.go`, `fsm.go`, `membership.go`, `node.go`, `snapshot.go`, `status.go`
- `internal/` — `kv.go`, `database.go`, `snapshot.go`, `handlers.go`, `routes.go`, `middleware.go`, `metrics.go`, `json.go`, `legacy.go`, `migration.go`
- `cmd/nexus-admin/` — `check`, `export`, `export-raft`, `import`, `verify`
- `tests/` — `consensus/`, `storage/`, `server/`, `admin/` (symlinked to production files so `go test -race ./...` tests unexported internals cleanly)
- `web/` — embedded dashboard updated with Raft/KV applied indexes, snapshot index, and cluster members

## Testing

```sh
go vet ./...
go test -v -race ./...
go test -run=^$ -bench=. -benchmem ./tests/storage
```
