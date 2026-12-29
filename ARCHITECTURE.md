# Nexus Architecture

Nexus is a distributed, persistent key-value store backed by Raft consensus, a write-ahead log (WAL), atomic snapshots, and an embedded web dashboard.

## Package Map

| Package | Purpose | Files |
| :--- | :--- | :--- |
| `main` | `nexus-server` entrypoint: config, startup recovery, HTTP server, graceful shutdown, and `NEXUS_DEMO=1` admin controls | `main.go`, `demo.go` |
| `cmd/nexus-admin` | Offline & data-transfer CLI (`check`, `export`, `import`, `verify`) | `cmd/nexus-admin/main.go` |
| `internal` | HTTP API (`chi`), KV coordinator, in-memory `Store[V]`, CSV `WAL`, JSON `Snapshot[V]`, metrics, and export helpers | `internal/*.go` |
| `internal/raft` | Raft consensus engine: state machine, elections, log replication, JSON hard-state persistence, membership, and HTTP/JSON RPC transport | `internal/raft/*.go` |
| `web` | Embedded static assets (`index.html`, `app.css`, `app.js`) served at `/` and `/static/*` | `web/embed.go` |

## Request Flow

- **Write (`POST /set`, `POST /del`)**:
  1. `internal/http.go` (`handleMutation`) decodes and validates `key`/`val`.
  2. `raft.Node.Submit` (`internal/raft/replication.go`) checks leadership, assigns the next log index and current term, appends the entry to `n.log`, and persists `HardState` to `<walPath>.raft`.
  3. `sendHeartbeats` / `replicateToPeer` sends `AppendEntries` over HTTP (`HTTPTransport`) to `/raft/append-entries` on each peer (empty `Entries` slices act as heartbeats).
  4. On a follower, `AppendEntries` works in two steps:
     - **Replication RPC:** verifies `PrevLogIndex`/`PrevLogTerm`, truncates any conflicting uncommitted suffix, appends the new entries to `n.log`, and persists `HardState` before replying `Success: true`.
     - **Next heartbeat or write RPC:** once a majority has acked, the leader raises `LeaderCommit`; the follower advances `commitIndex = min(LeaderCommit, lastMatched)`, persists `HardState`, and calls `applyCommitted` → `KV.ApplyRaft`.
  5. On the leader, `advanceCommitIndex` finds the highest index in the current term replicated to a majority, updates `commitIndex`, persists `HardState`, and calls `applyCommitted` (`KV.ApplyRaft`, which fsyncs the KV WAL before updating the in-memory `Store`).
  6. `Submit` observes `entry.Idx <= n.lastApplied` and returns `idx` to the HTTP handler, which responds with `200 OK`.
- **Read (`GET /get`, `GET /list`)**:
  - Served directly from the local node's in-memory `Store` (works on both leader and followers; follower reads may lag briefly behind the leader).
- **Snapshot (`POST /snapshot` or periodic timer)**:
  - `KV.Snapshot` copies the in-memory map under a brief lock, writes `wal.log.snap` atomically via temp file + rename, and truncates compacted entries from `wal.log`.

## Where to Look

- **Add or change an HTTP endpoint**: `internal/http.go`
- **Change KV durability, WAL format, or snapshotting**: `internal/kv.go`, `internal/wal.go`, `internal/snapshot.go`
- **Change Raft types or node lifecycle**: `internal/raft/types.go`, `internal/raft/node.go`
- **Change Raft leader election**: `internal/raft/election.go`
- **Change Raft log replication or commitment**: `internal/raft/replication.go`
- **Change Raft hard-state persistence or recovery**: `internal/raft/storage.go`
- **Change Raft HTTP RPC transport or cluster membership**: `internal/raft/transport.go`, `internal/raft/membership.go`
- **Change CLI flags, env vars, or startup checks**: `main.go`
