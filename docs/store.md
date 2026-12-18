# `internal/store.go` — In-Memory Map

A generic, thread-safe key-value map. Knows nothing about persistence.

```go
type Store[V any] struct {
    mu   sync.RWMutex
    m    map[string]V
    term int // reserved for future multi-node use
}
```

## Methods

| Method | Lock | Notes |
|---|---|---|
| `NewMap[V]()` | — | Constructor |
| `Get(key)` | RLock | `(zero, false)` when missing |
| `Set(key, val)` | Lock | Overwrites existing values |
| `Del(key)` | Lock | Deleting a missing key is a no-op |
| `Snapshot()` | RLock | Returns a deep-enough copy; safe to use after release |
