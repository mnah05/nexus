# Follow a write through Nexus

Every client `SET` and `DEL`—as well as each new leader's election `NOOP`—follows the same Raft consensus and application path, whether the cluster has one voter or many.

## Write path

1. **Leadership check and proposal:** When you send `POST /set` for `color=blue`, the [HTTP handler](../internal/http.go) validates the JSON and calls [ReplicateEntry](../internal/raft/replication.go). A follower returns HTTP 403 with its known leader address (or HTTP 503 if no leader is currently known).
2. **Local Raft append:** The proposal loop rechecks the term and assigns the next index under the state mutex. A separate lock serializes storage updates. The state mutex is free during log writes, syncs and peer calls.
3. **Replication and quorum commit:** Each peer has a dedicated replication worker. Once a majority of configured voters acknowledges the matching proposal (or immediately for a one-voter node), the leader rechecks leadership and term, persists and `fsync`s `commitIndex` strictly before waking the apply loop.
4. **Dedicated apply loop:** A single [applyLoop](../internal/raft/persistence.go) goroutine reads committed entries in index order without holding the Raft mutex and calls [KV.ApplyRaft](../internal/kv.go). `ApplyRaft` writes and `fsync`s `(op, idx, term, key, val)` to the KV WAL, then updates the in-memory map (or advances only the `(LastIdx, LastTerm)` watermark for `NOOP`).
5. **Client response and disconnect:** The leader returns the committed index only after local `ApplyRaft` succeeds. If the client's HTTP context cancels mid-proposal, the handler returns immediately without canceling or rolling back the in-flight Raft proposal—callers must treat timeouts and disconnects as indeterminate.

Reads (`GET /get`, `GET /list`) read the receiving node's in-memory map directly, so a follower can return stale data. A follower that missed entries catches up via [heartbeat repair](raft.md) even when clients are idle.

## Restart and recovery

A KV snapshot stores the map and the `(LastIdx, LastTerm)` watermark of its last included record. KV captures both under the mutation lock, releases the lock while saving the snapshot via temp-file `fsync` + `os.Rename` + parent-directory `fsync`, then compacts the KV WAL through that index. Writes during the save have higher indices and survive compaction.

On startup, KV loads the snapshot and replays newer KV WAL records (including `NOOP` markers). [OpenNode](../internal/raft/persistence.go) then validates `appliedIdx <= commitIndex <= lastRaftLogIndex` and verifies that the KV `(appliedIdx, appliedTerm)` watermark matches the Raft log entry at `appliedIdx`. If KV has applied 1 and Raft has committed 2, `OpenNode` drains entry 2 through `ApplyRaft` before starting timers or serving traffic. Entry 3 stays pending even if it is already on disk. See [TestCommitBeforeApplyRecovery](../internal/raft/storage_test.go).

For the implementation behind each step, see the [source map](architecture.md).
