# Raft code map

[core.go](../internal/raft/core.go) holds one `Node` for all three roles. [membership.go](../internal/raft/membership.go) validates the fixed voter set. [node.go](../internal/raft/node.go) starts and stops the node and reports its status.

| Source | What to follow |
| --- | --- |
| [election.go](../internal/raft/election.go) | `run` checks election and heartbeat deadlines. `startElection` persists the self-vote and appends one current-term `NOOP` on victory. `RequestVote` checks term, vote and log freshness. |
| [entries.go](../internal/raft/entries.go) | `Submit` handles clients. `replicate` uses `AppendEntries` for heartbeats and data. `advanceCommit` checks the majority and term. |
| [persistence.go](../internal/raft/persistence.go) | `persist` orders log and metadata writes. `apply` delivers committed commands to KV and completes indexed waiters, including startup replay. |
| [storage.go](../internal/raft/storage.go) | `load` opens and validates the metadata and log before `OpenNode` checks the KV history. |
| [transport.go](../internal/raft/transport.go) and [HTTP router](../internal/http.go) | Send and receive the two RPC pairs over HTTP. |

New to the Raft code? Start with the [3-server mental model and write walkthrough](how-it-works.md#mental-model-three-servers-a-b-c). See the [cluster guide](raft-election.md) to observe elections locally and the [refactor inventory](slim-raft.md) for the original declarations and checks.

## Restart and recovery

For a node using `n1.wal`, keep these four files together on persistent storage and restart with the same `NODE_ID` and `PEERS` (peer order may vary). Stop the node before copying the files.

| File | Contents |
| --- | --- |
| `n1.wal.raft` | Versioned metadata: `NODE_ID`, canonical sorted voters, `uint64` term, vote, and commit index |
| `n1.wal.raft.log` | Ordered Raft entries (`SET`, `DEL`, `NOOP`) with `uint64` terms, including pending proposals |
| `n1.wal` | Applied KV operations (`SET`, `DEL`, `NOOP`) since the snapshot |
| `n1.wal.snap` | Optional KV snapshot with the `(LastIdx, LastTerm)` applied watermark |

### Durability and cross-log validation

- **Atomic POSIX durability:** Metadata updates (`n1.wal.raft`), KV snapshots (`n1.wal.snap`), and KV WAL compaction write to a temporary file in the target directory, `fsync` the temp file, `os.Rename` into place, and `fsync` the parent directory.
- **Commit before apply:** The leader persists and `fsync`s `commitIndex` strictly *before* waking [apply](../internal/raft/persistence.go) to call `KV.ApplyRaft`. On `commitIndex` persistence failure or `ApplyRaft` failure, the node fails closed (`/healthz` and `/readyz` return HTTP 503).
- **Unbounded Raft log vs. compacted KV WAL:** KV snapshots compact only the KV WAL. Raft log truncation and `InstallSnapshot` are deferred so the Raft log entry at `appliedIdx` remains available for startup validation.
- **Startup cross-log checks:** [OpenNode](../internal/raft/persistence.go) enforces `appliedIdx <= commitIndex <= lastRaftLogIndex` and verifies that KV's `(appliedIdx, appliedTerm)` matches the Raft log entry at `appliedIdx` before starting timers or serving HTTP. It also compares the snapshot and each retained KV WAL record with the corresponding Raft history. Mismatched KV and Raft timelines, missing history, checksum errors, or changed membership refuse startup and leave files untouched.
- **Pending entries and uncertainty:** A proposal can remain pending if quorum is lost or a client disconnects mid-request. On failover, the new leader immediately appends a `NOOP` in its current term so prior-term entries commit as soon as a majority acknowledges the `NOOP`. Followers catch up via heartbeat repair even while clients are idle.

## Upgrading and migrating

Use `nexus-admin` (`go run ./cmd/nexus-admin <command>`) for pre-flight checks, offline upgrades, and legacy migrations.

### 1. Fresh deployment

1. Create a deployment manifest (`cluster.json`) listing every voter's `id` and `peers`, and verify all voters agree:
   ```sh
   go run ./cmd/nexus-admin check cluster.json
   ```
2. Start each node with an empty data directory and `NEXUS_MEMBERSHIP=cluster.json`. Wait for `GET /raft/status` to report `"writable": true` on the leader (after its initial `NOOP` commits) before sending writes.

### 2. Existing Raft deployment (offline upgrade)

For older Raft metadata that lacks membership or uses signed `int` terms:

1. Stop writes and stop all nodes cleanly.
2. Back up every node's KV and Raft files (`*.wal`, `*.wal.snap`, `*.wal.raft`, `*.wal.raft.log`) **together as a matched set**. Never mix KV files from one backup with Raft files from another.
3. Verify the original `NODE_ID` and complete voter list in `cluster.json` (`nexus-admin check cluster.json`).
4. Upgrade each node's files into a new path offline:
   ```sh
   go run ./cmd/nexus-admin upgrade cluster.json node1:8001 /old/n1.wal /new/node1
   ```
   Use an existing parent directory and a **new directory** for each voter. This command creates `/new/node1/wal.log` and its matching snapshot, metadata and Raft log. Positive legacy JSON terms retain their numeric values. The original files stay untouched.
5. Coordinate the upgrade across all voters before restarting them. For this three-voter example, start the first node with the command below. Use its original identity, complete peer list and matching deployment manifest.
   ```sh
   PORT=8001 NEXUS_MEMBERSHIP=cluster.json go run . /new/node1/wal.log node1:8001 node2:8002,node3:8003
   ```

### 3. Legacy standalone KV data (export / import / verify)

Startup refuses KV files that have no matching Raft history. To migrate standalone KV data into a fresh Raft cluster:

1. Stop the legacy server and back up its `wal.log` and `wal.log.snap`.
2. Export the snapshot + replayed WAL state offline:
   ```sh
   go run ./cmd/nexus-admin export /old/wal.log > export.json
   ```
3. Boot a fresh Raft cluster and keep other writers stopped. Find a writable leader using `GET /raft/status`. Replace port 8001 in the examples with its actual port.
4. Import through the leader's normal Raft write API (preserves empty values, delimiters, and multiline strings):
   ```sh
   go run ./cmd/nexus-admin import http://localhost:8001 export.json
   ```
5. Verify all keys and values. Restart the target cluster, rediscover its leader and repeat the comparison before cutover. An interrupted import may have written a prefix. Inspect the target and use a fresh empty destination for a full retry.
   ```sh
   go run ./cmd/nexus-admin verify http://localhost:8001 export.json
   ```

### Rollback rehearsal

Rehearse rollback before cutover: always back up and restore each node's KV and Raft directories together so `(appliedIdx, appliedTerm)` cross-log validation passes. If the new cluster has already accepted writes, reconcile those changes before returning to an older backup.
