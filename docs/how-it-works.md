# Follow a write through Nexus

Every client `SET` and `DEL`—as well as each new leader's election `NOOP`—follows the same Raft consensus and application path, whether the cluster has one voter or many.

## Write path

1. The [HTTP handler](../internal/http.go) validates `POST /set` for `color=blue` and calls [Submit](../internal/raft/entries.go). A follower returns `ErrNotLeader`. HTTP clients receive 403 with a known leader address or 503 if no leader is known.
2. The leader checks its role and term again when the commit worker accepts the command. It assigns the next index, syncs the Raft entry, registers a waiter for that index and calls `replicate`.
3. `replicate` sends one batch per idle peer without holding the state mutex. A missing prefix triggers a retry for that peer. `advanceCommit` includes the leader in the majority and only advances directly to entries from the leader’s current term. The election `NOOP` can commit pending older entries without another client write.
4. After `persist` syncs the new commit index, [apply](../internal/raft/persistence.go) calls [KV.ApplyRaft](../internal/kv.go) in order, outside the Raft mutex. KV syncs the WAL before updating the map. A `NOOP` advances only the applied watermark.
5. The waiter receives the index after local application. A client can cancel while waiting for admission or a result. Once persistence starts, the command can still commit after a disconnect, so its outcome is uncertain to that client.

Reads (`GET /get`, `GET /list`) read the receiving node's in-memory map directly, so a follower can return stale data. A follower that missed entries catches up via [heartbeat repair](raft.md) even when clients are idle.

## Restart and recovery

A KV snapshot stores the map and the `(LastIdx, LastTerm)` watermark of its last included record. KV captures both under the mutation lock, releases the lock while saving the snapshot via temp-file `fsync` + `os.Rename` + parent-directory `fsync`, then compacts the KV WAL through that index. Writes during the save have higher indices and survive compaction.

On startup, KV loads the snapshot and replays newer KV WAL records (including `NOOP` markers). [OpenNode](../internal/raft/persistence.go) then validates `appliedIdx <= commitIndex <= lastRaftLogIndex` and verifies that the KV `(appliedIdx, appliedTerm)` watermark matches the Raft log entry at `appliedIdx`. If KV has applied 1 and Raft has committed 2, `OpenNode` drains entry 2 through `ApplyRaft` before starting timers or serving traffic. Entry 3 stays pending even if it is already on disk. See [TestCommitBeforeApplyRecovery](../internal/raft/storage_test.go).

For the implementation behind each step, see the [source map](architecture.md).
