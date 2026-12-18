# Follow a write through Nexus

Every client `SET` and `DEL`—as well as each new leader's election `NOOP`—follows the same Raft consensus and application path, whether the cluster has one voter or many.

## Mental model: three servers (`A`, `B`, `C`)

Imagine a 3-server cluster where **A** is the leader and **B** and **C** are followers. A client wants to store:

```text
SET name Nauman
```

Every server keeps two separate things:

- **Raft log:** A durable record of operations the server has received.
- **KV database:** The actual key-value data that clients read.

Keeping these separate is essential: an operation is recorded in the Raft log *before* it is applied to the KV database.

### Step 1: The client sends a write

The client sends `SET name Nauman` to **A**. **A** receives it through [`Submit()`](../internal/raft/entries.go), saves the operation in its Raft log, and does **not** execute it against the KV database yet.

| Server | Role | Raft log | KV database |
| --- | --- | --- | --- |
| **A** | Leader | `SET name Nauman` | *Empty* |
| **B** | Follower | *Empty* | *Empty* |
| **C** | Follower | *Empty* | *Empty* |

Why not execute it immediately? Because if **A** crashes right now, **B** and **C** know nothing about this operation—telling the client it succeeded would risk losing acknowledged data on failover.

### Step 2: A replicates the operation to B and C

[`replicate()`](../internal/raft/entries.go) sends the entry to peers. **B** receives it through [`AppendEntries()`](../internal/raft/entries.go), saves it in its own Raft log, and acknowledges **A**. Suppose **C** is temporarily unavailable:

| Server | Role | Raft log | KV database |
| --- | --- | --- | --- |
| **A** | Leader | `SET name Nauman` | *Empty* |
| **B** | Follower | `SET name Nauman` | *Empty* |
| **C** | Unavailable | *Empty* | *Empty* |

Now 2 out of 3 servers have the operation durably in their Raft logs.

### Step 3: A decides the operation is committed

[`advanceCommit()`](../internal/raft/entries.go) checks whether a majority holds the entry:

- Does **A** have it? Yes.
- Does **B** have it? Yes.
- Does **C** have it? No.

Total: **2 out of 3**—majority achieved. Assuming the entry belongs to **A**'s current term, **A** persists the new `commitIndex`.

### Step 4: A executes the operation

[`apply()`](../internal/raft/persistence.go) takes the committed operation from the Raft log and updates the KV database:

| Server | Role | Raft log | KV database |
| --- | --- | --- | --- |
| **A** | Leader | `SET name Nauman` | `name = Nauman` |
| **B** | Follower | `SET name Nauman` | *Empty* |
| **C** | Unavailable | *Empty* | *Empty* |

**A** can now reply to the client that the write succeeded. Later, **A** informs **B** of the updated `commitIndex` so **B** applies `name = Nauman` too; when **C** comes back online, it catches up via replication.

### Function summary

| Function | Think of it as |
| --- | --- |
| [`Submit()`](../internal/raft/entries.go) | Accept a client's write |
| [`persist()`](../internal/raft/persistence.go) | Save the operation and commit state to disk |
| [`replicate()`](../internal/raft/entries.go) | Send the operation to other servers |
| [`AppendEntries()`](../internal/raft/entries.go) | Receive and save the operation on a follower |
| [`advanceCommit()`](../internal/raft/entries.go) | Check whether a majority has saved it |
| [`apply()`](../internal/raft/persistence.go) | Execute the committed operation against the KV database |

## Under the hood: write path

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
