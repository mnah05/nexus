# Running a Raft cluster

Each node starts as a follower. If its randomized election timeout (300–500 ms by default) expires, it becomes a candidate and requests votes. In a `2f + 1` voter cluster, `f + 1` votes elect a leader (1 for 1 voter, 2 for 3, 3 for 5, and so on). Immediately upon winning, the leader proposes a `NOOP` entry in its current term to commit any prior-term entries. The leader sends heartbeats every 100 ms, and any node that learns of a higher term from a valid member steps down.

## Observe an election

Use the disposable local three-node demo. `make cluster-start` launches three nodes with `NEXUS_DEMO=1` so the dashboard enables local demo controls; `make cluster-clean` deletes `/tmp/nexus_cluster`. For automated parameterized tests across 1, 3, 5, and 7 voters, run `go test -race -count=1 ./internal -run TestElectionAndWrites -v`.

```sh
# Start 3 demo nodes in the background (:8001, :8002, :8003)
make cluster-start

# Check cluster status across all 3 nodes
make cluster-status

# Open the embedded Web Dashboard in your browser
make open-ui

# Gracefully terminate all cluster nodes
make cluster-stop

# Delete cluster data, including WALs, Raft logs, and snapshots
make cluster-clean
```

Run `make cluster-status` to find the leader. Stop that node from the dashboard (demo-only controls), then check status again. The two remaining nodes can elect a replacement. A restarted node recovers its own history; it can serve stale reads while the leader repairs missed entries in batches after a rejected heartbeat. Election timing depends on scheduling and peer responses.

For write and read behavior, see the [request walkthrough](how-it-works.md). For the implementation, recovery rules, and upgrades, see the [Raft code map](raft.md).
