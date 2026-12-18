# `internal/wal.go` — Write-Ahead Log

The KV write-ahead log (WAL) records each committed operation (`SET`, `DEL`, or `NOOP`) during `ApplyRaft` before it changes the in-memory map. A snapshot lets KV discard older KV WAL records. The [Raft log](raft.md) separately stores proposals before commitment and is retained without truncation.

## Why CSV?

Simple, human-readable (`1,SET,1,foo,bar`), debuggable with any editor, and `encoding/csv` handles quoting of keys/values containing commas or newlines. No custom binary format to maintain.

## Methods

| Method | Purpose |
|---|---|
| `OpenWal(path)` | Opens/creates the file with `O_APPEND\|O_CREATE\|O_RDWR` and acquires an exclusive advisory file lock (`flock`) |
| `AppendAt(idx, op, term, key, val)` | Writes one committed record at its assigned index `idx` and `uint64` `term`, flushes, and `fsync`s |
| `ReadAll()` | Re-reads every entry from disk (used by recovery) |
| `TruncateBefore(idx)` | Atomically compacts records at or below `idx` while retaining newer writes |

Each `AppendAt` flushes the CSV writer and `fsync`s the file before updating the map. Recovery rejects torn records, unknown operations, and index gaps. Snapshot and WAL replacements use a synced temporary file, `os.Rename`, and a parent-directory `fsync`. The WAL writer holds an exclusive advisory lock across replacement. Use a regular file on a filesystem supporting `flock` and directory sync.
