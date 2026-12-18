# `internal/store_test.go` — Store Tests

Unit tests for the in-memory store. Run with:

```sh
go test -race ./...
```

The `-race` flag matters: the concurrency test is designed to expose
data races under the race detector.

## Coverage

| Test | Verifies |
|---|---|
| `TestStoreGetSet` | Basic set/get round-trip; missing keys return `(zero, false)` |
| `TestStoreSetOverwrite` | Setting an existing key replaces the value |
| `TestStoreDel` | Delete removes the key; deleting a missing key is a safe no-op |
| `TestStoreConcurrent` | Eight goroutines set and read the same key while four delete it. Each loops 10,000 times |
| `TestStoreGenericTypes` | Works with `string` and struct value types |
| `TestSnapshotGenericTypes` | Round trips integer and struct values and loads an absent snapshot |
| `TestSnapshotAtomic` | Checks that the target exists and the temporary file is gone after a successful save |

## Design note

Tests share one key where contention is wanted (`TestStoreConcurrent`)
to maximize collision probability, and use distinct keys elsewhere to
keep assertions deterministic.
