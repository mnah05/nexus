# `internal/kv.go` — Core Service

Ties the WAL, in-memory store, and snapshotting together. All business
rules live here.

## Methods

| Method | Purpose |
|---|---|
| `NewKV(walPath)` | Opens WAL, recovers state, starts snapshot goroutine |
| `Recover()` | Snapshot first, then WAL replay (see below) |
| `Get(key)` | Reads from memory only — never touches the WAL |
| `List()` | Point-in-time copy of the whole map |
| `Set(key, val)` | **WAL append first**, then apply to map; returns WAL index |
| `Del(key)` | Same order as Set; logs the delete before removing |
| `Snapshot()` | Capture map and index under lock, save snapshot, then compact through captured index |
| `SetTiming(d)` | Re-configures the interval (`0` disables auto-snapshots) |


See the [request walkthrough](how-it-works.md) for replication and recovery.
