# Source map

Start with the [request walkthrough](how-it-works.md), then use this table to find the implementation.

| Source | Responsibility |
|---|---|
| [main.go](../main.go) | Startup, cluster configuration, admin controls and shutdown |
| [internal/http.go](../internal/http.go) | Request validation, routing and JSON responses |
| [internal/kv.go](../internal/kv.go) | Write ordering, snapshots and recovery |
| [internal/store.go](../internal/store.go) | Concurrent in-memory map |
| [internal/wal.go](../internal/wal.go) | Append, replay and compaction |
| [internal/walentry.go](../internal/walentry.go) | CSV record format |
| [internal/snapshot.go](../internal/snapshot.go) | Save and load the snapshot file |
| [internal/raft/core.go](../internal/raft/core.go) | Raft types, configuration and interfaces |
| [internal/raft/methods.go](../internal/raft/methods.go) | Elections, replication and commit handling |
| [internal/raft/transport.go](../internal/raft/transport.go) | Peer HTTP client |
| [internal/metrics.go](../internal/metrics.go) | Operational metrics |
| [web/embed.go](../web/embed.go) | Embed dashboard assets |
| [web/app.js](../web/app.js) | Dashboard interactions |

## Tests

[http_test](../internal/http_test.go) · [kv_test](../internal/kv_test.go) · [raft_test](../internal/raft/raft_test.go) · [store_test](../internal/store_test.go)
