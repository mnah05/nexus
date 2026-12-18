# Follow a write through Nexus

## One node

When you send the README’s `POST /set` for `color=blue`, the [HTTP handler](../internal/http.go) validates the JSON and calls [KV.Set](../internal/kv.go). Under the mutation lock, KV appends a SET record to the write-ahead log (WAL), then updates the in-memory map. The response includes the record index. A later `GET /get?key=color` reads the map directly.

## Three nodes

The same request takes a different path when [startup](main.md) configures Raft. A follower returns HTTP 403 with its known leader address. On the leader, [ReplicateEntry](../internal/raft/methods.go) proposes the entry to peers. After a majority acknowledges it, the leader commits it and calls `KV.ApplyRaft` to write the assigned index and term to the local WAL and update the map. Followers apply entries as they learn the commit index. Reads use the receiving node’s map, so a follower can briefly return an older value.

## Restart and recovery

A snapshot stores the map and the index of its last included record. KV captures both under the mutation lock, releases it while saving the snapshot, then compacts the WAL through that index. Writes during the save have higher indices and survive compaction. On startup KV loads the snapshot, replays newer WAL records in order, and resumes indexing after the recovered state.

For the implementation behind each step, see the [source map](architecture.md).
