# Nexus Architecture

Nexus is a distributed, persistent key-value store backed by Raft consensus, durable `bbolt` (v1.5.1) storage, Labstack Echo HTTP routing, atomic `bbolt` backups, and an embedded web dashboard.

## Package Map

| Package | Purpose | Files |
| :--- | :--- | :--- |
| `main` | `nexus-server` entrypoint: config, fail-closed startup preflight, Echo HTTP server, graceful shutdown, and `NEXUS_DEMO=1` admin controls | `main.go`, `demo.go` |
| `cmd/nexus-admin` | Offline & data-transfer CLI (`check`, `migrate`, `export`, `import`, `verify`) | `cmd/nexus-admin/main.go` |
| `internal` | HTTP API (Labstack Echo), `bbolt`-backed `KV` service, atomic backup writer, metrics, and legacy migration/export helpers | `routes.go`, `handlers.go`, `middleware.go`, `json.go`, `kv.go`, `database.go`, `snapshot.go`, `metrics.go`, `migration.go`, `legacy.go` |
| `internal/raft` | Raft consensus engine (unchanged): elections, log replication, JSON hard-state persistence, membership, and HTTP/JSON RPC transport | `node.go`, `election.go`, `replication.go`, `storage.go`, `transport.go`, `membership.go`, `types.go` |
| `web` | Embedded static assets (`index.html`, `app.css`, `app.js`) served at `/` and `/static/*` | `web/embed.go` |

### Where things live

| Concern | Location |
| :--- | :--- |
| Routes & static serving | `internal/routes.go` |
| HTTP handlers | `internal/handlers.go` |
| Middleware (request ID, logging, CORS) | `internal/middleware.go` |
| Strict JSON decoding | `internal/json.go` |
| KV service & Raft apply loop | `internal/kv.go` |
| `bbolt` schema, watermark & digest | `internal/database.go` |
| Atomic backup writer | `internal/snapshot.go` |
| Operational metrics | `internal/metrics.go` |
| Migration & legacy export | `internal/migration.go`, `internal/legacy.go` |
| Raft consensus | `internal/raft/` (`node.go`, `election.go`, `replication.go`, `storage.go`, `transport.go`, `membership.go`, `types.go`) |

## Storage & Path Layout

The server CLI path argument `BASE` (default `wal.log`) maps to:

- `BASE.db` — Authoritative `bbolt` database (`internal.NewKV(BASE + ".db")`).
- `BASE.raft` — Raft hard state and log (`raft.Config.StatePath`).
- `BASE.db.snap` — Atomic `bbolt` backup written via `Tx.WriteTo` (temp file + rename).
- `BASE`, `BASE.snap` — Legacy CSV WAL / JSON snapshot, untouched after offline migration.

Startup preflight (`checkFiles` in `main.go`) fails closed on incomplete pairs (e.g., `.db` without `.raft` or vice versa), orphan backups (`.db.snap` without `.db` and `.raft`), non-regular files, and legacy files without `.db`. An empty standalone zero-byte `BASE` is permitted as a fresh-node exception. Once both `BASE.db` and `BASE.raft` exist, the new pair is authoritative.

### bbolt Schema and Digest

- **`data` bucket**: stores applied key/value entries directly in `bbolt`.
- **`metadata` bucket**: stores `schema_version=1`, `last_applied_index` (`uint64` big-endian), `last_applied_term` (`uint64` big-endian), and `history_hash` (incremental SHA-256 over the previous digest plus `idx`, `term`, and length-prefixed framed `op`, `key`, and `val`). At index 0, `last_applied_term` is 0, `data` is empty, and `history_hash` is `SHA-256("")`.
- **Initializer & durability**: `internal.InstallDatabase(path string, applied []raft.Entry) error` validates the applied prefix, writes a same-directory `0600` temp file, runs `db.Sync()`, closes and `fsync`s the file, reopens read-only to verify metadata and exact state, publishes via hard link (`os.Link`, refusing overwrite), and `fsync`s the parent directory.
- **Lock timeout**: `bbolt` is opened with a `1s` lock timeout (`dbLockTimeout`).

## Request Flow, Limits, and Consistency

- **Limits**: key `1 KB` (`1024` B), value `1 MB` (`1024*1024` B), HTTP mutation body `8 MB`, control/vote JSON `64 KB`, Raft `AppendEntries` `8 MB` (`MaxAppendBytes`), `nexus-admin` JSON `64 MB`.
- **Write (`POST /set`, `POST /del`)**:
  1. Echo handler (`internal/handlers.go`) decodes strict JSON (`internal/json.go`) and validates `key`/`val`.
  2. `raft.Node.Submit` checks leadership, appends the entry to the Raft log, and persists `HardState` to `BASE.raft`.
  3. `AppendEntries` replicates entries to peers over `/raft/append-entries`. Followers append uncommitted entries to `BASE.raft` only; they are **not** written to `BASE.db` until committed.
  4. **Current-term commit rule & `NOOP`**: A leader directly commits only entries from its current term; upon election it appends a `NOOP` entry so prior-term entries can commit indirectly once replicated to a majority.
  5. Both leader and followers replay committed entries sequentially into `KV.ApplyRaft`, updating `data` and `metadata` in a single atomic `bbolt` write transaction.
  6. **Exact entry acknowledgement**: `Submit` returns `idx` only after verifying `entry.Idx <= n.lastApplied`, `entry.Idx <= n.lastLogIndex()`, and `n.log[entry.Idx-1] == entry`.
- **Read (`GET /get`, `GET /list`)**:
  - Served locally from `BASE.db` via `bbolt` MVCC read transactions (`get`, `list`, `stats`). No leader check or read-index barrier is performed: reads may be stale and are **not linearizable**.
- **Backup (`POST /snapshot`, `POST /config/snapshot`)**:
  - `POST /snapshot` and `POST /config/snapshot` are **leader-only** (`403` with `leader` on followers). `interval_secs: 0` disables automatic backups; configured intervals are **non-persistent** (default `5m` on restart).
  - `saveDatabaseBackup` streams a consistent view via `bbolt` `Tx.WriteTo` into a same-directory `0600` temp file, `fsync`s, closes, atomically renames over `BASE.db.snap`, and `fsync`s the parent directory.
  - **No compaction / no `InstallSnapshot`**: neither `BASE.db` nor `BASE.raft` is compacted, and Raft does not send `InstallSnapshot` RPCs.
- **Metrics (`GET /metrics`)**:
  - Reports HTTP counters, operation counters, and `kv` status including `kv.applied_index` (replaces `next_wal_idx`).

## Validation, Migration, and Recovery

- **Startup validation (`ValidateHistory`)**: Before serving, checks `bbolt` `metadata` (`schema_version`, watermark, `history_hash`) and compares `raft.StateAt(prefix[:lastIdx])` against the `data` bucket exactly. Uncommitted entries live only in `BASE.raft`; only committed entries past the applied watermark are replayed.
- **Offline migration (`internal.Migrate`)**:
  - Triggered via `nexus-admin migrate BASE NODE_ID [PEERS]`.
  - Validates `BASE.raft` identity/membership/log, optional `BASE.snap`, and retained legacy CSV `BASE` (including final-state comparison against `raft.StateAt`).
  - Preserves the exact recovered applied point even when `commitIndex` is ahead, and installs `BASE.db` via `InstallDatabase` without overwriting existing files or modifying legacy `BASE`/`BASE.snap`.
  - **Limitation**: Migration cannot prove history that was already compacted away into a legacy snapshot.
- **Standalone export**: `nexus-admin export` (`internal.ExportLegacy`) supports only standalone term-zero legacies (`LastTerm == 0`, no `.raft`/`.raft.log` files).
- **Rollback vs post-election recovery**: Roll back only before restart using a matching stopped-node `BASE.db` + `BASE.raft` pair. After elections or new writes occur on a majority, restoring older files on a node risks lost acknowledged writes, stale terms, or divergent history (rejected by `ValidateHistory` on startup).

## Shutdown Order

`main.go` preserves the graceful shutdown order: `raftNode.Drain()`, HTTP `server.Shutdown` (10s timeout), `raftNode.Close()`, and `kv.Close()`.
