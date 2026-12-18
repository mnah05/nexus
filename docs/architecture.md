# Reading order and source map

Start at [main.go](../main.go). Read through configuration validation, `OpenNode`, and `NewRouter`, then switch to the [request walkthrough](how-it-works.md). Save [demo.go](../demo.go) for the local three-node demo section.

## Reading order

| Question | Follow these calls | Test to read |
|---|---|---|
| Where does `color=blue` go? | [POST /set](../internal/http.go) → [Submit](../internal/raft/entries.go) → [apply](../internal/raft/persistence.go) → [KV.ApplyRaft](../internal/kv.go) → [Store.Set](../internal/store.go). Compare [GET /get](../internal/http.go). | [TestHTTPConsistentJSONResponses](../internal/http_test.go) |
| Why does the next index survive a snapshot? | Read [KV.Snapshot](../internal/kv.go) beside [KV.Recover](../internal/kv.go). Find where both use the `(LastIdx, LastTerm)` watermark. | [TestKVRecoveryPreservesMonotonicIndex](../internal/kv_test.go) |
| Who may accept writes? | [Membership](../internal/raft/membership.go) → [Raft roles and timing](../internal/raft/core.go) → `startElection` → `RequestVote`. Find when each voter saves its `uint64` term and vote. | [TestPersistentVoteAndTerm](../internal/raft/storage_test.go) |
| When does a write become visible? | Follow [Submit](../internal/raft/entries.go) → [replicate and advanceCommit](../internal/raft/entries.go) → [persist](../internal/raft/persistence.go) → [apply](../internal/raft/persistence.go) → [KV.ApplyRaft](../internal/kv.go). | [TestElectionAndWrites](../internal/consensus_test.go) |
| What survives a crash? | [OpenNode](../internal/raft/persistence.go) → [on-disk state](../internal/raft/storage.go) → [recovery rules](raft.md#restart-and-recovery). Compare the last log index, commit index, and KV `(appliedIdx, appliedTerm)`. | [TestCommitBeforeApplyRecovery](../internal/raft/storage_test.go) |
| What does the dashboard observe? | [pollClusterNodes and pollMetrics](../web/app.js) → [HTTP endpoints](http.md) → [metrics](../internal/metrics.go). Demo cards poll localhost ports 8001–8003 only when `NEXUS_DEMO=1` is enabled. | [TestHTTPObservabilityEndpoints](../internal/http_test.go) |

## Design decisions

- **Concurrency.** `mu` protects in-memory state. `serial` orders durable changes. The sender copies entries under `mu` and releases it for RPCs. Each peer has at most one append in flight per term. The commit worker can sync disk without blocking heartbeats. A single `apply` goroutine calls `KV.ApplyRaft` outside `mu`.
- **Leader `NOOP` on election:** Immediately upon winning an election (including for a one-voter node), the leader proposes a `NOOP` in its current term so any uncommitted prior-term entries can commit as soon as a majority acknowledges the `NOOP`.
- **Snapshot work is split into phases:** KV captures the map and `(LastIdx, LastTerm)` watermark under the KV lock, releases it while saving the snapshot atomically, then compacts only KV WAL records at or below that watermark.
- **Raft depends on interfaces:** Peer transport (`NodeTransport`) and KV application (`PersistentStore` / `ApplyStore`) are separated from consensus. [storage_test.go](../internal/raft/storage_test.go) and [raft_test.go](../internal/raft/raft_test.go) use in-process fakes with real Raft files, while [consensus_test.go](../internal/consensus_test.go) tests full HTTP clusters across 1, 3, 5, and 7 voters.
- **Local reads:** `GET /get` and `GET /list` avoid a round trip to the leader, so followers can return stale data.
- **Two logs:** The Raft log records proposals before consensus (and is retained without truncation so cross-log startup validation always has the entry at `appliedIdx`); the KV WAL records committed operations (`SET`, `DEL`, `NOOP`) during `ApplyRaft` and is compacted by KV snapshots.

## Source map

| Source | Responsibility |
|---|---|
| [main.go](../main.go) | Startup, membership/deployment validation, Raft + KV wiring, and shutdown |
| [demo.go](../demo.go) | Demo-only `/admin/*` controls gated behind `NEXUS_DEMO=1` |
| [internal/http.go](../internal/http.go) | Request validation, routing, leader hints, and JSON responses |
| [internal/kv.go](../internal/kv.go) | `ApplyRaft`, snapshots, and KV recovery |
| [internal/store.go](../internal/store.go) | Concurrent in-memory map |
| [internal/wal.go](../internal/wal.go) | AppendAt, replay, file locking, and atomic compaction |
| [internal/walentry.go](../internal/walentry.go) | CSV record format (`SET`, `DEL`, `NOOP`, `uint64` term) |
| [internal/snapshot.go](../internal/snapshot.go) | Atomic snapshot save and load |
| [internal/migration.go](../internal/migration.go) | Offline KV export for legacy standalone data |
| [internal/raft/core.go](../internal/raft/core.go) | `Node`, roles and timing |
| [internal/raft/node.go](../internal/raft/node.go) | Lifecycle, shutdown, readiness and `Status` |
| [internal/raft/membership.go](../internal/raft/membership.go) | Fixed odd-voter membership parsing, validation, and `ClusterID` |
| [internal/raft/deployment.go](../internal/raft/deployment.go) | Shared `NEXUS_MEMBERSHIP` deployment manifest loader |
| [internal/raft/election.go](../internal/raft/election.go) | `VoteArgs`, `VoteReply`, the ticker, elections and `RequestVote` |
| [internal/raft/entries.go](../internal/raft/entries.go) | `Entry`, `AppendArgs`, `AppendReply`, `Submit`, `AppendEntries`, replication, repair and majority commit |
| [internal/raft/persistence.go](../internal/raft/persistence.go) | `ApplyStore`, `OpenNode` cross-log validation, `persist`, `apply` |
| [internal/raft/storage.go](../internal/raft/storage.go) | `load`, checksums, durable `uint64` metadata, atomic rename, log writes, suffix truncation |
| [internal/raft/upgrade.go](../internal/raft/upgrade.go) | Offline upgrade from legacy Raft metadata to versioned membership + `uint64` terms |
| [internal/raft/transport.go](../internal/raft/transport.go) | Peer HTTP client |
| [cmd/nexus-admin/main.go](../cmd/nexus-admin/main.go) | Operator CLI (`check`, `upgrade`, `export`, `import`, `verify`) |
| [internal/metrics.go](../internal/metrics.go) | Operational metrics |
| [web/embed.go](../web/embed.go) | Embed dashboard assets |
| [web/app.js](../web/app.js) | Dashboard interactions |

## Tests

[http_test](../internal/http_test.go) · [cluster_http_test](../internal/cluster_http_test.go) · [consensus_test](../internal/consensus_test.go) · [durability_test](../internal/durability_test.go) · [kv_test](../internal/kv_test.go) · [raft_test](../internal/raft/raft_test.go) · [store_test](../internal/store_test.go) · [storage_test](../internal/raft/storage_test.go) · [raft_recovery_test](../internal/raft_recovery_test.go) · [main_test](../main_test.go) · [nexus-admin_test](../cmd/nexus-admin/main_test.go)
