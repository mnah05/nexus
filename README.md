# Nexus KV

A persistent, distributed key-value store built with Go and Raft consensus. It provides leader election, replicated writes, read replicas, atomic snapshots, WAL durability, and an embedded web dashboard.

Returning to the codebase? Start with the [reading order and design decisions](docs/architecture.md). It pairs each code path with a test.

## Demo

[Watch the Nexus demo video on Vimeo](https://vimeo.com/1224922983?share=copy&fl=sv&fe=ci)

## Quick Start

```sh
make run
```

In another terminal, check `curl -s http://127.0.0.1:8080/raft/status`. Once `writable` is true, write and read a key.

```sh
curl -s -X POST localhost:8080/set -H 'Content-Type: application/json' -d '{"key":"color","val":"blue"}'
curl -s 'localhost:8080/get?key=color'
```

The write returns `ok`, the log index `idx`, and the key and value. The read returns `{"key":"color","val":"blue"}`. [Follow this request through the code](docs/how-it-works.md).

### Run a one-voter node

`make run` starts a one-voter Raft node on `:8080` using `wal.log`, `wal.log.raft`, and `wal.log.raft.log`. It listens on `127.0.0.1`, elects itself, commits an initial `NOOP`, and routes all writes through Raft.

### Run a three-node demo cluster

```sh
make cluster-start   # Starts demo nodes on free ports 8001-8003 (NEXUS_DEMO=1)
make open-ui         # Open the cluster dashboard
make cluster-stop    # Stop the cluster
make test            # Run tests with the race detector
make smoke           # Test real processes on isolated loopback ports with Python 3
```

Every deployment—including a one-voter node—requires [Raft history](docs/raft.md#restart-and-recovery) alongside the KV files, with a fixed positive odd voter count (`1, 3, 5, 7, ...`). `NEXUS_DEMO=1` enables the dashboard's local `/admin/*` demo controls only for the `/tmp/nexus_cluster` 3-node layout; normal deployments omit `NEXUS_DEMO`.

### Five-voter and larger odd clusters

For a 5-voter cluster (or any odd size `2f + 1`), give each node its own data path, `PORT`, `NODE_ID`, and a comma-separated `PEERS` list containing the other `2f` voters. You can generate and validate a deployment manifest before launch:

```sh
# Example: generate 5-voter peer lists for node1:8001 .. node5:8005
python3 -c '
import json
nodes = [f"node{i}:{8000+i}" for i in range(1, 6)]
print(json.dumps([{"id": n, "peers": ",".join(p for p in nodes if p != n)} for n in nodes], indent=2))
' > cluster.json
go run ./cmd/nexus-admin check cluster.json
```

Use canonical lower-case hostnames or IP addresses. The host in `NODE_ID` must resolve to a local interface and be reachable by the other voters. Pass `NEXUS_MEMBERSHIP=cluster.json` to each node so startup verifies its local `NODE_ID` and `PEERS` match the shared manifest. See [upgrading and migrating](docs/raft.md#upgrading-and-migrating) for `nexus-admin` upgrade, export, import, and verify workflows.

Docker Compose is also supported:

```sh
make docker-up
make docker-down
```

## API

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `GET` | `/` | Web dashboard |
| `GET` | `/get?key=<k>` | Read a value |
| `GET` | `/list` | List all values |
| `POST` | `/set` | Replicated leader write |
| `POST` | `/del` | Replicated leader delete |
| `POST` | `/snapshot` | Persist state and compact the WAL |
| `POST` | `/config/snapshot` | Set the automatic snapshot interval |
| `GET` | `/raft/status` | Raft state and leader |
| `GET` | `/healthz` | Health check |
| `GET` | `/readyz` | Readiness check |
| `GET` | `/metrics` | Operational metrics |

## Development

Run tests directly with:

```sh
go test -v -race ./...
```

See the [architecture](docs/architecture.md), [Raft guide](docs/raft-election.md), [raft code map](docs/raft.md), and [consensus roadmap](docs/raft-roadmap.md) for more detail.
