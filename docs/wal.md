# `internal/wal.go` — Write-Ahead Log

An append-only CSV log. This is the durability layer: nothing is applied
to the map until it exists here.

## Why CSV?

Simple, human-readable (`1,SET,0,foo,bar`), debuggable with any editor,
and `encoding/csv` handles quoting of keys/values containing commas or
newlines. No custom binary format to maintain.

## Methods

| Method | Purpose |
|---|---|
| `OpenWal(path)` | Opens/creates the file with `O_APPEND\|O_CREATE\|O_WRONLY` |
| `Append(op, term, key, val)` | Writes one record under a mutex, flushes, returns its index |
| `ReadAll()` | Re-reads every entry from disk (used by recovery) |
| `AppendAt` | Persist a replicated record at its assigned index |
| `TruncateBefore` | Remove records through the snapshot index and retain newer writes |

Ordinary appends flush the CSV writer to the OS page cache. A power loss can therefore lose recent writes.
