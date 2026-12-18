# `internal/kv.go` — Core Service

Ties the KV WAL, in-memory store, and snapshotting together. Raft decides which replicated operations this service may apply; there are no direct `Set` or `Del` bypasses.

## Methods

| Method | Purpose |
|---|---|
| `NewKV(walPath)` | Opens the KV WAL with an exclusive file lock and recovers state from snapshot + WAL |
| `recover()` | Loads snapshot (and its `(LastIdx, LastTerm)` watermark) first, then replays newer WAL records |
| `Get(key)` | Reads from memory only—never touches the WAL |
| `List()` | Point-in-time copy of the whole map |
| `ApplyRaft(op, idx, term, key, val)` | Under the KV mutation lock, validates `op` (`SET`, `DEL`, `NOOP`), `term > 0`, `idx == LastIdx()+1`, and `term >= LastTerm()`; writes and `fsync`s the KV WAL via `AppendAt`, then updates the map (for `SET`/`DEL`) and advances `(LastIdx, LastTerm)` |
| `NextIdx()` | Returns `LastIdx() + 1` |
| `LastIdx()` / `LastTerm()` | Return the applied KV watermark `(idx, uint64 term)` |
| `WAL.SetNextIdx(next)` | Sets the expected next WAL index after recovery |
| `Snapshot()` | Captures the map and `(LastIdx, LastTerm)` watermark under lock, releases the lock to save the snapshot atomically, then compacts the KV WAL through the captured watermark |
| `SetTiming(d)` | Configures the automatic snapshot interval (`0` disables auto-snapshots) |

See the [request walkthrough](how-it-works.md) for replication and recovery.
