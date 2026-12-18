# Running a Raft cluster

Each node starts as a follower. If its randomized election timeout (300–500 ms by default) expires, it becomes a candidate and requests votes. In a three-node cluster, two votes elect a leader. The leader sends heartbeats every 100 ms. A node that learns of a higher term steps down.

## Observe an election

```sh
# Start 3 nodes in the background (:8001, :8002, :8003)
make cluster-start

# Check cluster status across all 3 nodes
make cluster-status

# Open the embedded Web Dashboard in your browser
make open-ui

# Gracefully terminate all cluster nodes
make cluster-stop

# Delete cluster data, including WALs and snapshots
make cluster-clean
```

Run `make cluster-status` to find the leader. Stop that node from the dashboard, then check status again. The two remaining nodes can elect a replacement. Election timing depends on scheduling and peer responses.

For write and read behavior, see the [request walkthrough](how-it-works.md). For the implementation, see the [Raft code map](raft.md).
