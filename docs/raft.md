# Raft code map

Start in [core.go](../internal/raft/core.go) for the roles, RPC messages and `ApplyStore` interface. [methods.go](../internal/raft/methods.go) implements the node lifecycle. Follow `Run` to the election timer, `startElection` to voting, and `ReplicateEntry` to majority acknowledgement and application. On the receiving peer, start at `HandleAppendEntries`.

[transport.go](../internal/raft/transport.go) sends the vote and append requests. The [HTTP router](../internal/http.go) dispatches them to the receiving node. See the [cluster guide](raft-election.md) to observe elections locally.
