# `internal/store.go` — In-Memory Map

A generic, thread-safe key-value map. Knows nothing about persistence.

```go
type Store[V any] struct {
    mu sync.RWMutex
    m  map[string]V
}
```

## Methods

| Method | Lock | Notes |
|---|---|---|
| `NewMap[V]()` | — | Constructor |
| `Get(key)` | RLock | `(zero, false)` when missing |
| `Set(key, val)` | Lock | Overwrites existing values |
| `Del(key)` | Lock | Deleting a missing key is a no-op |
| `Snapshot()` | RLock | Copies the map. Reference values still share their underlying data. |
| `Len()` | RLock | Counts keys without copying the map |

[Node](../internal/raft/core.go) owns the active term.
