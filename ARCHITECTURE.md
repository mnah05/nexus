# Nexus Architecture

Nexus is a distributed, persistent key-value store backed by Raft consensus, a write-ahead log (WAL), atomic snapshots, and an embedded web dashboard.

## Package Map

| Package | Purpose | Files |
| :--- | :--- | :--- |
| `main` | `nexus-server` entrypoint: config, startup recovery, HTTP server, graceful shutdown, and `NEXUS_DEMO=1` admin controls | `main.go`, `demo.go` |
| `cmd/nexus-admin` | Offline & migration CLI (`check`, `upgrade`, `export`, `import`, `verify`) | `cmd/nexus-admin/main.go` |
| `internal` | HTTP API (`chi`), KV coordinator, in-memory `Store[V]`, CSV `WAL`, JSON `Snapshot[V]`, metrics, and legacy migration | `internal/*.go` |
| `internal/raft` | Raft consensus engine: elections, log replication, membership, CRC32+JSON disk storage, and HTTP peer transport | `internal/raft/*.go` |
| `web` | Embedded static assets (`index.html`, `app.css`, `app.js`) served at `/` and `/static/*` | `web/embed.go` |

## Request Flow

- **Write (`POST /set`, `POST /del`)**:
  1. `internal/http.go` (`handleMutation`) decodes and validates `key`/`val`.
  2. `raft.Node.ReplicateEntry` submits a proposal to `proposalLoop` on the leader.
  3. `replicator` workers send `AppendEntries` RPCs over HTTP to `/raft/append-entries` on peers.
  4. Once a majority acknowledges, `advanceCommitLocked` persists `HardState` before publishing the new `commitIndex`.
  5. `applyLoop` calls `KV.ApplyRaft`, which appends and fsyncs the KV `WAL` before updating the in-memory `Store`.
  6. `waitApplied` unblocks the HTTP handler, which returns `200 OK` with `idx`.
- **Read (`GET /get`, `GET /list`)**:
  - Served directly from the local node's in-memory `Store` (works on both leader and followers).
- **Snapshot (`POST /snapshot` or periodic timer)**:
  - `KV.Snapshot` copies the in-memory map under a brief lock, writes `wal.log.snap` atomically via temp file + rename, and truncates compacted entries from `wal.log`.

## Where to Look

- **Add or change an HTTP endpoint**: `internal/http.go`
- **Change KV durability, WAL format, or snapshotting**: `internal/kv.go`, `internal/wal.go`, `internal/snapshot.go`
- **Change Raft election, replication, or commit rules**: `internal/raft/election.go`, `internal/raft/replication.go`, `internal/raft/persistence.go`
- **Change Raft on-disk format or peer HTTP RPCs**: `internal/raft/storage.go`, `internal/raft/transport.go`
- **Change CLI flags, env vars, or startup checks**: `main.go`, `internal/raft/membership.go`
