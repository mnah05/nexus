# `internal/walentry.go` — Log Record Format

Each KV WAL record has five CSV fields. There is no header row. A quoted value can span multiple lines.

## Record layout

```
1,NOOP,1,,
2,SET,1,foo,bar
3,DEL,1,foo,
```

| Field | Type | Meaning |
|---|---|---|
| `Idx` | `uint64` | Monotonic sequence number, starts at 1 |
| `Op` | string | `SET`, `DEL`, or `NOOP` (`OpType`) |
| `Term` | `uint64` | Non-zero Raft term for the committed entry |
| `Key` | string | The key being written/deleted (empty for `NOOP`) |
| `Val` | string | New value; empty for `DEL` and `NOOP` |

## Functions

- `(e WALEntry) toRecord() []string` — struct → CSV row.
- `entryFromRecord(rec []string) (WALEntry, error)` — CSV row → struct, validating field count (must be exactly 5), `Op` (`SET`/`DEL`/`NOOP`), `Idx`, and `uint64` `Term` with descriptive errors (`wal: malformed record...`, `wal: bad idx...`).

## Why both directions matter

`AppendAt` serializes on the way in; `ReadAll` deserializes on the way out. The CSV reader normalizes CRLF to LF inside quoted fields. `toRecord` adds an extra carriage return before each CRLF so the value survives replay. See [TestRaftRecoveryPreservesCRLF](../internal/raft_recovery_test.go).

The parser checks field count, operation type, and numeric syntax. KV recovery rejects unknown operations and `term == 0` during replay. A valid CSV record can still contain altered data; checksums protect the [Raft files](raft.md).
