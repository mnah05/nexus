# Nexus Architecture

Nexus is a distributed, persistent key-value store backed by Raft consensus, a write-ahead log (WAL), atomic snapshots, and an embedded web dashboard.

## Package Map

| Package | Purpose | Files |
| :--- | :--- | :--- |
| `main` | `nexus-server` entrypoint: config, startup recovery, HTTP server, graceful shutdown, and `NEXUS_DEMO=1` admin controls | `main.go`, `demo.go` |
| `cmd/nexus-admin` | Offline & migration CLI (`check`, `upgrade`, `export`, `import`, `verify`) | `cmd/nexus-admin/main.go` |
| `internal` | HTTP API (`chi`), KV coordinator, in-memory `Store[V]`, CSV `WAL`, JSON `Snapshot[V]`, metrics, and legacy migration | `internal/*.go` |
| `internal/raft` | Nexus Raft adapter: membership, deployment manifests, HTTP peer transport, and `KV.ApplyStore` bridge | `internal/raft/*.go` |
| `internal/raft` | Staged Raft consensus engine: elections, check-quorum, `ReadIndex`, snapshots/`InstallSnapshot`, client dedup, membership changes/learners, batching/pipelining, pre-vote/transfer, and deterministic fault-injection harness | `internal/raft/*.go` |
| `web` | Embedded static assets (`index.html`, `app.css`, `app.js`) served at `/` and `/static/*` | `web/embed.go` |

## Request Flow

- **Write (`POST /set`, `POST /del`)**:
  1. `internal/http.go` (`handleMutation`) decodes and validates `key`/`val`.
  2. `raft.Node.Submit` checks leadership, appends the command durably, and registers a waiter for its index.
  3. `replicate` sends `AppendEntries` over HTTP to `/raft/append-entries` on each idle peer. Empty batches are heartbeats.
  4. `advanceCommit` finds the highest index held by a majority. For an entry from the current term, `persist` syncs the commit index before publishing it.
  5. `apply` calls `KV.ApplyRaft` in index order. The KV syncs its WAL before updating the map.
  6. The waiter for that index receives the result and the handler returns `200 OK` with `idx`.
- **Read (`GET /get`, `GET /list`)**:
  - Served directly from the local node's in-memory `Store` (works on both leader and followers).
- **Snapshot (`POST /snapshot` or periodic timer)**:
  - `KV.Snapshot` copies the in-memory map under a brief lock, writes `wal.log.snap` atomically via temp file + rename, and truncates compacted entries from `wal.log`.

## Where to Look

- **Add or change an HTTP endpoint**: `internal/http.go`
- **Change KV durability, WAL format, or snapshotting**: `internal/kv.go`, `internal/wal.go`, `internal/snapshot.go`
- **Change Raft election, replication, or commit rules**: `internal/raft/engine.go`, `internal/raft/readindex.go`, `internal/raft/snapshot.go`, `internal/raft/confchange.go`
- **Change Raft on-disk format or peer HTTP RPCs**: `internal/raft/storage.go`, `internal/raft/transport.go`, `internal/raft/node.go`
- **Change CLI flags, env vars, or startup checks**: `main.go`, `internal/raft/membership.go`
