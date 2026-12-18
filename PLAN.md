# Raft-only writes for Nexus

**Status** — Implemented. The [verification matrix](#verification-matrix) covers the local test environment. Production upgrades and rollback remain operator procedures.

## Verification record

See the [slim Raft inventory and verification](docs/slim-raft.md) for the follow-up refactor, code counts and failover checks.

- Baseline on 2026-12-18 passed the build, uncached tests, race detector, vet and whitespace checks.
- Rechecking the reorganized Raft code exposed failures in self-sender rejection, cancellation and heartbeats during commit sync, large-entry catch-up, masked KV WAL corruption and legacy CRLF export. The [Raft regression tests](internal/raft/boundaries_test.go) and [recovery tests](internal/raft_recovery_test.go) now exercise these cases.
- `make smoke` runs the [process test](scripts/smoke.py) against isolated 1-, 3-, 5- and 7-voter clusters. It verifies convergence, leader replacement where possible, snapshot recovery and restore from matched backup copies. Multi-voter tests also reject restart without peers and compare the files before and after refusal. The [migration tests](cmd/nexus-admin/main_test.go) use temporary data.
- The [operator guide](docs/raft.md) covers deployment checks, offline upgrade, import, verification and rollback.

### Local verification on 2026-12-18

The build, uncached tests, race tests, vet and whitespace checks passed. The local process run produced these results after restore. Terms and indices may differ on later runs because elections add entries.

| Voters | Leader ID | Term | Commit | Applied (index, term) |
| --- | --- | --- | --- | --- |
| 1 | `localhost:64943` | 2 | 5 | (5, 2) |
| 3 | `127.0.0.1:64981` | 3 | 6 | (6, 3) |
| 5 | `127.0.0.1:65140` | 3 | 6 | (6, 3) |
| 7 | `127.0.0.1:65427` | 3 | 6 | (6, 3) |

The IDs above are temporary test addresses. No production files were used.

## Goal

Every client `SET` and `DEL`—along with leader-originated `NOOP` entries—must follow the same Raft consensus and application path for any positive odd number of voting nodes, including one.

```text
Client (SET / DEL) or New Leader (NOOP)
  ↓
Raft             Submit or startElection assigns (index, term) under lock.
                 persist syncs locally. replicate sends RPCs without holding mu.
  ↓
Commit           A majority acknowledges a current-term entry. The leader syncs commitIndex.
  ↓
Apply loop       Dedicated apply goroutine wakes and applies committed entries in index order
  ↓
KV WAL           ApplyRaft() writes and fsyncs (op, index, term, key, val)
  ↓
In-memory map    Store.Set or Store.Del (NOOP advances watermark only, no map mutation)
  ↓
Client success   Leader returns the committed index after local ApplyRaft() succeeds

```

The **Raft log** records proposals before consensus. The **KV WAL** records committed operations (including `NOOP` markers) during application. An entry can exist in the Raft log without being visible to readers. Keep both logs.

A follower may receive an entry before it learns the commit index. It waits until the leader confirms commitment and the matching log prefix is present. The leader can respond to the client as soon as local application succeeds, before every follower has applied the entry.

## Scope and assumptions

* **Fixed odd membership:** Membership is fixed for a deployment. Support any odd size at bootstrap. Changing a running cluster from one to three or more voters requires a separate membership-change design.
* **Unbounded Raft log (compaction deferred):** KV snapshots compact and bound the KV WAL, keeping KV storage bounded. Raft log truncation and `InstallSnapshot` RPCs are intentionally out of scope for this change. Consequently, Raft log disk usage and Raft restart scan time grow with total committed history until Raft log compaction is implemented.
* **Leader `NOOP` on election:** Immediately upon winning an election, the new leader appends a `NOOP` entry in its current term so any uncommitted entries from previous terms can commit as soon as a majority acknowledges the `NOOP`, without waiting for a new client write.
* **Local reads:** Keep local `GET` and `LIST` reads. Followers can return stale data. Linearizable reads are outside this change.
* **No client deduplication:** Client-level idempotency keys and retry deduplication are out of scope. Callers must handle indeterminate outcomes on timeout or disconnect.
* **Local storage recovery:** Snapshotting and recovery are local storage operations. They must never submit recovered commands as new Raft proposals.
* **API compatibility:** Preserve existing client request and success response formats. Remove the optional standalone write mode.
* **Demo separation:** Keep the three-node demo as an example. Production election, replication, and restart logic must work independently of demo ports and node counts.

## Quorum and election rules

Count the local voter exactly once. For a validated peer list that excludes this node, use integer division.

```go
n := len(peers) + 1
quorum := n/2 + 1

```

| Voters | Other peers per node | Votes to elect | Acknowledgements to commit | Unavailable voters tolerated |
| --- | --- | --- | --- | --- |
| 1 | 0 | 1 | 1 | 0 |
| 3 | 2 | 2 | 2 | 1 |
| 5 | 4 | 3 | 3 | 2 |
| 7 | 6 | 4 | 4 | 3 |
| 9 | 8 | 5 | 5 | 4 |
| 2f + 1 | 2f | f + 1 | f + 1 | f |

Use the **configured voter count** even when peers are offline. For example, a five-node cluster with only two reachable members cannot elect a leader or commit a new write. Reject even sizes as a Nexus deployment rule. Raft itself allows even sizes.

## Implementation sequence

### 1. Capture existing behavior and prepare test fixtures

Files include [Raft tests](internal/raft/raft_test.go), [HTTP cluster tests](internal/cluster_http_test.go), [recovery tests](internal/raft_recovery_test.go), and [durability tests](internal/durability_test.go).

* [x] Record baseline results for the verification commands below. Preserve coverage for WAL locking, sync errors, atomic compaction, snapshot recovery, and follower catch-up.
* [x] Build a reusable cluster fixture parameterized by voter count. Give every node a unique ID, its own data directory, and the same complete membership. Allow tests to isolate, stop, restart, and inject latency or faults on individual nodes.
* [x] Provide a one-node fixture that starts a real Raft node, waits for election (and initial `NOOP` commit) with a bounded deadline, and exposes the HTTP router. Replace tests that use a nil Raft node to enable writes.
* [x] Add a recording test store implementing `ApplyRaft(op string, idx uint64, term uint64, key, val string) error` that captures every applied operation (including `NOOP`), index, and `uint64` term. Include controlled failure hooks before `commitIndex` sync, before KV WAL sync, and before map mutation.
* [x] Add test helpers for failover with uncommitted prior-term entries (so failover tests explicitly verify `NOOP`-driven commitment) and for canceling client HTTP contexts while replication is in flight.

**Exit check** — Tests can observe proposals, committed entries, `NOOP` records, and applied KV state separately, and can inject crashes or disconnects at each boundary.

### 2. Validate membership and make startup Raft-only

Files include [main.go](main.go), [core.go](internal/raft/core.go), [persistence.go](internal/raft/persistence.go), and [storage.go](internal/raft/storage.go).

* [x] Resolve CLI overrides and environment variables once. For fresh data with no peers, default the node ID to `localhost:PORT` if omitted. Require a stable, reachable identity for multi-node deployments.
* [x] Parse comma-separated peers, trim whitespace, and reject empty elements, duplicates, self references, invalid addresses, and even total voter counts. Distinguish an intentionally empty list from malformed input.
* [x] Standardize Raft term representation to `uint64` across Raft state, persisted metadata, RPC payloads, and Raft log records so negative terms are unrepresentable and 32/64-bit encoding cannot drift.
* [x] Persist the local ID and canonical sorted voter set with versioned Raft metadata. Enforce POSIX atomic rename durability for metadata updates: write to a temp file in the target directory, `fsync` the temp file, `os.Rename` into place, and `fsync` the parent directory.
* [x] Compare persisted membership before starting timers or serving requests. Accept reordered peers. Refuse missing, added, or substituted voters on restart.
* [x] Include a cluster membership identifier in vote and replication RPCs. Reject nonmembers and mismatched configurations before changing term, vote, or log state. Validate the same voter set across the deployment before first boot. A node cannot infer missing voters from an empty configuration alone.
* [x] Define an explicit upgrade step for older Raft metadata that lacks membership (or uses signed `int` term encoding), as described in Section 6. Never assume that missing peer settings on existing data authorize a one-voter cluster.
* [x] Replace the optional Raft branch with mandatory KV recovery, cross-log validation, `raft.OpenNode()`, `Run()`, and router setup. Start automatic snapshots only after Raft validates recovered state. On failure, release resources and exit without serving writes.
* [x] On shutdown, stop accepting new client proposals, allow in-flight wait contexts to drain or cancel cleanly without corrupting Raft state, stop Raft (including cleanly shutting down the dedicated apply goroutine), and then close KV. Keep peer RPCs available during elections. Report write availability separately from process health.

**Exit check** — A fresh default launch elects itself and commits its initial `NOOP`. Restarting a former three-node member without its peers fails safely before election.

### 3. Use one majority calculation, lock-safe concurrency, and leader `NOOP`

Files include [election.go](internal/raft/election.go), [entries.go](internal/raft/entries.go), [core.go](internal/raft/core.go), [persistence.go](internal/raft/persistence.go), and [transport.go](internal/raft/transport.go).

The current implementation already counts a self-vote, handles zero peers, and counts the leader's own append. Preserve these behaviors, centralize the majority calculation, and eliminate mutex contention across I/O and application.

* [x] Persist and `fsync` the new `uint64` term and self-vote (including parent directory sync on atomic metadata replace) before requesting votes. Check for a majority immediately after voting for self. For one voter, become leader without waiting for an RPC.
* [x] Count only distinct configured voters granting votes for the active election. Ignore stale replies. Step down and persist any higher term from a valid member. Retain randomized election timeouts and log freshness checks.
* [x] **Append a leader `NOOP` on election:** Immediately upon transitioning to leader (including the one-voter case), propose a `NOOP` entry in the leader's current term. Replicate and commit it through the normal replication path so any uncommitted entries from previous terms commit as soon as a majority acknowledges the `NOOP`.
* [x] **Do not hold the Raft mutex across I/O or `ApplyRaft()`:** Hold the core Raft state mutex only to verify leadership, assign the next `(term, index)`, update in-memory state, and enqueue replication or apply notifications. Release the mutex before executing peer RPCs or waiting on quorum so heartbeats are never stalled and slow peers cannot trigger election storms.
* [x] **Serialize local log appends cleanly:** Assign the current leader term and next Raft index under lock, and persist and `fsync` the local Raft log entry in index order before counting the leader's own acknowledgement. Use a separate persistence/append serialization mechanism if needed so disk syncs do not block concurrent state reads or heartbeat scheduling.
* [x] Count a follower only after it acknowledges the matching proposal durably. Heartbeats and unrelated repair responses cannot satisfy a proposal's quorum.
* [x] Complete once a majority is available, including the one-node case. Avoid waiting for every slow peer. Bound RPC lifetimes and handle late higher-term replies safely. Recheck leadership and term under the Raft mutex before advancing `commitIndex`.
* [x] **Explicit `fsync` ordering for `commitIndex`:** Advance `commitIndex` only through a current-term entry (either a client write or the leader's `NOOP`). Persist and `fsync` the updated `commitIndex` to disk strictly *before* signaling the apply goroutine to apply those entries to the KV WAL.
* [x] **Dedicated apply goroutine:** Drive all calls to `ApplyRaft()` from a single dedicated apply goroutine signaled whenever `commitIndex` advances (and drained during startup recovery). The apply goroutine reads committed entries in strict index order and invokes `ApplyRaft()` without holding the Raft mutex, preventing lock-ordering deadlocks with KV locks, snapshots, and health checks. Notify waiting proposal callers only after `ApplyRaft()` completes for their index.
* [x] **Client cancellation vs. proposal lifetime:** Allow proposal waiters to stop waiting and return immediately when their caller `ctx.Done()` fires (e.g., client disconnect or request timeout). Never attempt to cancel, truncate, or roll back an in-flight Raft proposal when a waiter disconnects—once replicated to peers, it may still commit.
* [x] On loss of quorum, return an error without applying uncommitted entries. Continue heartbeat retries and log repair for lagging followers. Document timeout and disconnect uncertainty for clients.

**Exit check** — For each tested size, a majority elects, commits its `NOOP` (unblocking prior-term entries), and commits writes while a minority cannot. Slow peer RPCs do not stall heartbeats, and `ApplyRaft()` never runs under the Raft mutex.

### 4. Remove all client write bypasses and standardize `ApplyRaft`

Files include [http.go](internal/http.go), [core.go](internal/raft/core.go), [election.go](internal/raft/election.go), [entries.go](internal/raft/entries.go), [kv.go](internal/kv.go), and [wal.go](internal/wal.go).

* [x] Require a live Raft dependency in `NewRouter`. Register Raft routes unconditionally. Route both `POST /set` and `POST /del` through `Submit(r.Context(), ...)` after input validation. Remove all nil-node fallback branches.
* [x] Preserve HTTP 403 with the leader hint for a known follower and HTTP 503 for unavailable consensus or no quorum. Define 503 for election windows with no known leader. Recheck errors returned during replication even if the initial leader check passed.
* [x] Handle HTTP client disconnects cleanly: if `r.Context().Done()` fires while awaiting quorum or local application, stop waiting and return from the HTTP handler without attempting to cancel or roll back the Raft proposal.
* [x] Standardize `ApplyRaft` on `ApplyStore` with a `uint64` term and make it mandatory:
```go
ApplyRaft(op string, idx uint64, term uint64, key, val string) error

```


Keep recovery-specific methods on `PersistentStore`. Update all test doubles and remove the runtime type assertion and `Set`/`Del` fallback in `Node.apply`.
* [x] Require a real application store on the production path. Never silently skip committed application. Use an explicit test double for election-only tests.
* [x] Remove `KV.Set()`, `KV.Del()`, and the local-index `WAL.Append()` after migrating their callers. Keep Raft storage's own append operation. Keep low-level map methods strictly internal for application and recovery.
* [x] Retain `NextIdx()`, `LastIdx()`, and `SetNextIdx()`, and track `LastTerm()` (as `uint64`) alongside `LastIdx()` for applied progress and cross-log restart validation. Only Raft allocates new operation indices and terms.
* [x] Keep `KV.ApplyRaft()` under the KV mutation lock:
* Accept only `SET`, `DEL`, and `NOOP`; reject unknown operations.
* Reject `term == 0`, duplicate indices, and index gaps; require `idx == LastIdx() + 1`.
* Write and `fsync` the record (including `NOOP`) to the KV WAL with `(op, idx, term, key, val)` before mutating in-memory state.
* For `SET` and `DEL`, update the in-memory map and advance `(LastIdx, LastTerm)`.
* For `NOOP`, leave the in-memory map untouched and advance `(LastIdx, LastTerm)` so both the KV WAL and watermark stay contiguous across elections.
* Return the committed index to the client only after `ApplyRaft()` succeeds locally.



**Exit check** — A source audit finds no route from a client mutation to the KV WAL or map that bypasses Raft commitment. `SET`, `DEL`, and `NOOP` all flow through the same contiguous `ApplyRaft()` path with `uint64` terms at every cluster size.

### 5. Verify restart, cross-log validation, and durability invariants

Files include [persistence.go](internal/raft/persistence.go), [kv.go](internal/kv.go), [snapshot.go](internal/snapshot.go), and [wal.go](internal/wal.go).

* [x] Restore the KV snapshot—including its persisted watermark `(appliedIdx, appliedTerm)`—and replay all subsequent KV WAL records (including `NOOP` records so the watermark advances identically to live execution).
* [x] **Cross-log bounds and term validation on startup:** Before serving traffic or starting timers:
* Require `appliedIdx ≤ commitIndex ≤ lastRaftLogIndex`.
* Whenever `appliedIdx` is greater than 0, verify that the KV watermark's `(appliedIdx, appliedTerm)` matches the `term` of the Raft log entry at `appliedIdx`.
* Refuse startup on bounds violations, term mismatches (such as mismatched KV and Raft backups from different timelines), missing required Raft history, or corrupt records. Preserve the original files untouched for operator diagnosis.


* [x] Replay only the committed range `(appliedIdx + 1) .. commitIndex` through `ApplyRaft()` before marking the node ready. Leave any uncommitted Raft log suffix invisible until Raft resolves it.
* [x] Keep snapshot contents and the `(appliedIdx, appliedTerm)` watermark consistent under the KV lock. Preserve KV WAL records newer than the snapshot watermark during atomic compaction.
* [x] **POSIX atomic rename durability:** For every atomic file replacement—Raft metadata updates, KV snapshots, and KV WAL compaction—write to a temporary file in the same directory, `fsync` the temp file before `os.Rename`, and `fsync` the parent directory afterward.
* [x] Note that KV snapshot compaction bounds only the KV WAL; Raft log records are retained without truncation (as noted in Scope and assumptions), ensuring the Raft log entry at `appliedIdx` remains available for startup cross-log term validation.
* [x] On `commitIndex` persistence failure or `ApplyRaft()` failure, stop the affected node from serving as healthy (fail closed). A committed entry cannot be rolled back because local KV application failed; recover it on restart.

| Interruption point | Required behavior after restart |
| --- | --- |
| Raft append before commit | No visible mutation from the uncommitted suffix |
| Quorum reached before `commitIndex` `fsync` | Entry remains uncommitted locally until leader re-establishes commit (or commits via new leader `NOOP`); never appears in KV WAL ahead of `commitIndex` |
| `commitIndex` `fsync`ed before KV WAL append | Replay applies the missing committed entry (`SET`, `DEL`, or `NOOP`) through `ApplyRaft()` |
| KV WAL `fsync`ed before map update | Restore map and `(appliedIdx, appliedTerm)` from KV WAL without appending a duplicate |
| Snapshot saved before WAL compaction | Skip KV WAL records at or below the snapshot watermark; validate `(appliedIdx, appliedTerm)` against Raft log |
| Concurrent writes during snapshot | Retain and recover all KV WAL records above the snapshot watermark |
| Mismatched KV and Raft backups restored together | `appliedTerm` fails to match Raft log term at `appliedIdx`; node refuses startup and preserves files |

### 6. Migrate existing installations

* [x] **Fresh deployment** — Bootstrap the validated voter set in a new data directory. Wait for a leader election and initial `NOOP` commit before sending writes.
* [x] **Existing Raft deployment** — Stop writes, back up every node's KV and Raft files together as a matched set, and verify the original node IDs and complete voter list. For legacy metadata lacking membership or using signed `int` terms, require an explicit offline upgrade using the verified membership and `uint64` term format. Ensure KV snapshot/WAL records persist `(appliedIdx, appliedTerm)` matching the retained Raft log. Preserve terms, votes, log entries, and commit indices. Coordinate the upgrade across all voters before restarting.
* [x] **Legacy standalone data** — Keep automatic startup refusal when KV data has no matching Raft history. Provide an offline export of the snapshot plus replayed WAL state. Import the resulting live keys into a fresh cluster through the leader's normal Raft write API. Use new Raft indices and `uint64` terms. Preserve empty values, delimiters, and multiline strings.
* [x] Compare complete key/value contents before and after import, restart the target, and compare again. Retain untouched backups. Rehearse rollback before cutover. Always back up and restore each node's KV and Raft directories together so cross-log term validation passes. After accepting new writes, reconcile those changes before returning to an older backup.

### 7. Update deployment examples and documentation

* [x] Update [README.md](README.md), [Makefile](Makefile), and [docker-compose.yml](docker-compose.yml). Make the default run target a one-voter Raft deployment. Show one-, three-, and five-voter configurations and how to generate peer lists for larger odd sizes.
* [x] Review the local admin restart helper and UI for hardcoded demo assumptions. Preserve each node's identity, membership, and storage paths on restart. Clearly label any demo-only controls.
* [x] Update architecture, HTTP, KV, WAL, startup, election, and recovery docs under [docs](docs/). Document the two logs, leader `NOOP` entries, unbounded Raft log growth vs. compacted KV WAL, `fsync` and atomic-rename durability, cross-log startup validation, leader discovery, stale reads, quorum loss, client disconnect/retry uncertainty, and upgrade steps.

## Verification matrix

Run the same parameterized election and write tests for 1, 3, 5, and 7 voters. Include larger odd sizes in quorum calculation tests. Use bounded waits for observed state changes instead of fixed sleeps.

| Scenario | Expected result |
| --- | --- |
| Fresh boot and restart | Exactly one leader in a stable connected cluster, initial `NOOP` committed, persisted `uint64` term, and matching `(appliedIdx, appliedTerm)` |
| One voter, no peers | Self-election, initial `NOOP` commit, successful `SET` and `DEL`, positive `uint64` terms, zero peer RPCs |
| Invalid configuration | Reject 2, 4, and 6 voters, duplicates, self peers, malformed lists, and changed membership |
| Healthy cluster | Leader returns committed index after local apply; replicas converge on matching logs, `NOOP` watermarks, and map contents |
| Slow minority | Majority commits without waiting for every peer; slow RPCs do not stall heartbeats or trigger spurious elections |
| Leader failover with uncommitted prior-term entry | Surviving majority elects a new leader, whose election `NOOP` commits the prior-term entry without requiring a new client write; KV WAL stays contiguous and map reflects only the real write |
| Leader failure with surviving majority | Remaining nodes elect a new leader and preserve all acknowledged writes |
| Loss of majority | No new successful write or uncommitted KV mutation; stopped single node provides no service |
| Partition heals | Former leader steps down, conflicting uncommitted suffix is repaired, and replicas converge |
| Client disconnect mid-proposal | Canceling HTTP `r.Context()` returns promptly without canceling or rolling back the Raft proposal; cluster converges cleanly |
| Concurrency under load (`-race`) | Concurrent writes, heartbeats, snapshots, and health checks complete without races or lock-ordering deadlocks |
| Duplicate or stale RPC replies | No extra vote, false quorum, or repeated KV application |
| Storage failure and restart | No premature success; `commitIndex` synced strictly before KV WAL; correct recovery at every interruption point in Section 5 |
| Cross-log timeline mismatch | Pairing KV and Raft files with equal `appliedIdx` but differing `term` refuses startup and leaves files untouched |
| Legacy migration | Verified data survives import and restart; ambiguous membership fails closed |

### Verification commands

Run from the repository root after each implementation phase that changes Go code.

```sh
go build ./...
go test -count=1 ./...
go test -race ./...
go vet ./...
git diff --check
make smoke
```

Before release, repeat the election, failover (including `NOOP` prior-term commit), client-disconnect, and snapshot-under-load tests under the race detector, and run process-level HTTP smoke tests with isolated storage for each supported test size. Record node IDs, `uint64` terms, committed indices, and `(appliedIdx, appliedTerm)` watermarks when diagnosing failures.

## Definition of done

* [x] There is one write and application path from Raft proposal (`SET`, `DEL`, and leader `NOOP`) through `commitIndex` `fsync`, dedicated apply goroutine, KV WAL `fsync`, and map update.
* [x] Every positive odd voter count uses the same election and commit rules, and newly elected leaders append a `NOOP` entry to unblock prior-term entries immediately. One voter needs no peer configuration.
* [x] `term` is represented as `uint64` end-to-end across Raft, `ApplyRaft()`, KV WAL, and snapshots.
* [x] The Raft state mutex is never held across peer RPCs, disk `fsync`s that stall heartbeats, or `ApplyRaft()`; `ApplyRaft()` runs strictly sequentially in a dedicated apply goroutine.
* [x] `commitIndex` is `fsync`ed strictly before KV WAL writes, and all atomic renames `fsync` both the temp file and the parent directory.
* [x] Client disconnects stop waiting without rolling back in-flight Raft proposals, and uncommitted proposals never reach the KV WAL or map.
* [x] Startup enforces `appliedIdx ≤ commitIndex ≤ lastRaftLogIndex` and cross-log `(appliedIdx, appliedTerm)` term matching against the Raft log, refusing mismatched timelines safely.
* [x] Losing peers or restarting with missing configuration cannot silently reduce the required majority.
* [x] Scope clearly documents that Raft log truncation and `InstallSnapshot` are deferred while KV snapshots compact only the KV WAL.
* [x] Recovery, snapshot, migration, partition, failover, and concurrency tests pass alongside the build, race detector, and static checks.
* [x] Operators can launch, upgrade, verify, and recover a cluster using the documented procedures.
