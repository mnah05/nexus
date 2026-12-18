# `main.go` — Entry Point

Configures membership, storage recovery, Raft consensus, HTTP serving, and graceful shutdown.

## What it does

1. **Resolves configuration once** — CLI overrides (`nexus-server [wal [node-id [peers]]]`) and environment variables (`PORT`, `NODE_ID`, `PEERS`, `NEXUS_MEMBERSHIP`).
   - `wal` defaults to `wal.log`; `PORT` defaults to `8080`.
   - For a fresh one-voter deployment with no `PEERS`, `NODE_ID` defaults to `localhost:<PORT>` if omitted. Multi-node deployments require an explicit `NODE_ID`. The listener binds to its host and the configured `PORT`. The default `localhost` host maps to `127.0.0.1`.
   - Comma-separated `PEERS` are trimmed and validated: empty elements, duplicates, self-references, invalid addresses, and even total voter counts are rejected.
   - If `NEXUS_MEMBERSHIP` is set, the deployment manifest is loaded and verified against the local `NODE_ID` and `PEERS` before opening storage.
2. **Preflights data files** — `checkFiles` verifies that KV and Raft files are either all absent (fresh boot) or all present as regular files, refusing orphan snapshots or incomplete KV/Raft sets so legacy standalone files cannot bypass Raft.
3. **Recovers KV and Raft state** — opens `internal.NewKV(walPath)`, then calls `raft.OpenNode(context.Background(), nodeID, m.Peers, kv, transport, walPath+".raft")` to validate cross-log bounds and `(appliedIdx, appliedTerm)` consistency and replay any committed-but-unapplied entries. Only after `OpenNode` succeeds does it start the periodic snapshot goroutine (`kv.SetTiming`). On any failure, resources are closed and the process exits without serving writes.
4. **Runs consensus and HTTP** — calls `raftNode.Run()` and serves [NewRouter](http.md) via `net/http`. When `NEXUS_DEMO=1` is set with the local `/tmp/nexus_cluster` demo layout, [demo.go](../demo.go) wraps the router with demo-only `/admin/*` controls on `127.0.0.1`.
5. **Graceful shutdown** — on `SIGINT` or `SIGTERM`, calls `raftNode.Drain()` to stop accepting new client proposals, shuts down the HTTP server (allowing up to 10 seconds while keeping peer RPCs clean), closes Raft (stopping the ticker and the commit and apply loops, then draining in-flight RPCs), and then closes KV.

Keep each node's data files, `NODE_ID`, and `PEERS` together across restarts. See [Raft recovery](raft.md#restart-and-recovery).

## Examples

```sh
go run .                                                                  # one-voter Raft node on :8080 (wal.log)
go run . /data/wal.log                                                    # custom WAL path
PORT=9090 go run .                                                        # custom port
PORT=8001 go run . n1.wal localhost:8001 localhost:8002,localhost:8003    # 3-voter cluster node
```
