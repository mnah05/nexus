# `internal/http.go` — HTTP API

The [chi router](../internal/http.go) validates requests, checks leadership, and maps service errors to HTTP responses. The dashboard uses the same endpoints.

`NewRouter(kv, raftNode)` requires a non-nil, recovered `*KV` and `*raft.Node` and registers all KV, Raft, and observability routes unconditionally.

## Routes

| Method | Path | Handler or call | Errors |
|---|---|---|---|
| `GET` | `/`, `/static/*` | [Embedded dashboard](../web/embed.go) | 404 for a missing asset |
| `GET` | `/get?key=k` | `kv.Get` | 400 invalid key, 404 when missing |
| `GET` | `/list` | `kv.List` | — |
| `POST` | `/set` | `raftNode.ReplicateEntry` (`OpSet`) | 400 invalid input, 403 follower with leader hint, 503 unavailable / no quorum |
| `POST` | `/del` | `raftNode.ReplicateEntry` (`OpDel`) | 400 invalid input, 403 follower with leader hint, 503 unavailable / no quorum |
| `POST` | `/snapshot` | `kv.Snapshot` | 403 follower, 500 snapshot failure |
| `POST` | `/config/snapshot` | `kv.SetTiming` | 400 invalid or missing interval, 403 follower |
| `GET` | `/raft/status` | `raftNode.Status()` snapshot | — |
| `POST` | `/raft/request-vote` | `raftNode.RequestVote` | 400 bad JSON, 503 handler failure |
| `POST` | `/raft/append-entries` | `raftNode.AppendEntries` | 400 bad JSON, 503 handler failure |
| `GET` | `/healthz` | Process and node availability (`Ready()` and `!kv.Closed()`) | 503 if node or KV is unavailable |
| `GET` | `/readyz` | Node and KV readiness | 503 if KV is closed or Raft has stopped |
| `GET` | `/metrics` | `GlobalMetrics.Summary` | — |

`/set` and `/del` require leadership. On these routes, a known follower answers `403` with `{"error":"not leader","leader":"<addr>"}`, while election windows with no known leader, lost quorum, or Raft unavailability return `503`. Snapshots and interval changes act locally on the leader and return 403 on other roles.

`GET /healthz` and `GET /readyz` report node availability separately from write availability (`writable` in `/readyz` and `/raft/status`). A follower can be healthy and ready while rejecting writes. The leader estimates write availability from recent peer contact and local application of its current term. Each write still needs its own quorum.

When `NEXUS_DEMO=1` is set for the local three-node `/tmp/nexus_cluster` demo, [demo.go](../demo.go) also registers demo-only controls `GET /admin/demo`, `POST /admin/shutdown`, `POST /admin/restart`, and `POST /admin/restart-peer` on `127.0.0.1`. Normal deployments do not expose `/admin/*`.

The browser API allows the same origin and cross-port requests between HTTP dashboard instances on `localhost` or `127.0.0.1` at ports 8001–8003 and 8080. The endpoints have no authentication. Restrict network access to trusted clients and peers.

## Conventions

- Send `{"key":"color","val":"blue"}` to `/set` and `{"key":"color"}` to `/del`. Keys must contain a non-space character and fit in 1,024 bytes. CR, LF, and NUL are forbidden in keys. Values in `/set` are required strings (empty `""` is allowed; missing or `null` is rejected) up to 1,048,576 bytes.
- Successful writes return JSON with `ok` and `idx`—the committed Raft log index—and `val` for `/set`.
- If the HTTP request context cancels while awaiting quorum or local application, the handler returns immediately without canceling or rolling back the in-flight Raft proposal. Callers must handle timeout/disconnect uncertainty.
- `/list` responds `application/json`.
- The snapshot interval defaults to 300 seconds on each process start. Configuration uses seconds (`interval_secs`); `0` disables the automatic snapshot goroutine entirely.
- `/get` always responds with JSON (`{"key":..., "val":...}`).

## Why chi

Same `net/http` handlers and stdlib types, plus composable middleware and clean method-based routing (`r.Get`, `r.Post`) without a heavy framework.
