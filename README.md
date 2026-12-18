# Nexus KV

A persistent, distributed key-value store built with Go and Raft consensus. It provides leader election, replicated writes, local reads, atomic snapshots, WAL durability, and an embedded web dashboard.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the package layout and request flow.

## Demo

[Watch the Nexus demo video on Vimeo](https://vimeo.com/1224922983?share=copy&fl=sv&fe=ci)

### Option 1: Using `make` (3-node demo + Web UI)

```sh
make cluster-start   # Builds nexus-server and starts 3 nodes on :8001, :8002, :8003 (NEXUS_DEMO=1)
make open-ui         # Opens http://localhost:8001 in your browser
make cluster-status  # Checks role/term/leader of all 3 nodes
make cluster-stop    # Stops the cluster
make cluster-clean   # Stops the cluster and deletes /tmp/nexus_cluster
```

`NEXUS_DEMO=1` enables the dashboard's local `/admin/*` demo controls only for the `/tmp/nexus_cluster` 3-node layout; normal deployments omit `NEXUS_DEMO`.

### Option 2: Manually in 3 terminals

Build the binary and create separate data directories:

```sh
go build -o nexus-server .
mkdir -p data/node1 data/node2 data/node3
```

Start each node in its own terminal:

```sh
# Terminal 1
PORT=8001 ./nexus-server data/node1/wal.log localhost:8001 localhost:8002,localhost:8003

# Terminal 2
PORT=8002 ./nexus-server data/node2/wal.log localhost:8002 localhost:8001,localhost:8003

# Terminal 3
PORT=8003 ./nexus-server data/node3/wal.log localhost:8003 localhost:8001,localhost:8002
```

Test the cluster with `curl`:

```sh
# Find the leader (look for "writable":true)
curl -s localhost:8001/raft/status
curl -s localhost:8002/raft/status
curl -s localhost:8003/raft/status

# Write to the leader (e.g. if :8001 is leader)
curl -X POST localhost:8001/set -H "Content-Type: application/json" -d '{"key":"name","val":"nexus"}'

# Read from any node
curl "localhost:8002/get?key=name"
```

## Quick Start

```sh
make run
```

In another terminal, check `curl -s http://127.0.0.1:8080/raft/status`. Once `writable` is true, write and read a key.

```sh
curl -s -X POST localhost:8080/set -H 'Content-Type: application/json' -d '{"key":"color","val":"blue"}'
curl -s 'localhost:8080/get?key=color'
```

The write returns `ok`, the log index `idx`, and the key and value. The read returns `{"key":"color","val":"blue"}`.

### Run a one-voter node

`make run` starts a one-voter Raft node on `:8080` using `wal.log`, `wal.log.raft`, and `wal.log.snap`. It listens on `127.0.0.1`, elects itself, commits an initial `NOOP`, and routes all writes through Raft.

### Deployment manifest

You can validate a deployment manifest (a JSON array of node `host:port` addresses) with `nexus-admin`:

```sh
echo '["localhost:8001","localhost:8002","localhost:8003"]' > cluster.json
go run ./cmd/nexus-admin check cluster.json
```

Pass `NEXUS_MEMBERSHIP=cluster.json` to each node so startup verifies its local `NODE_ID` and `PEERS` derive the same `cluster_id`.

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
| `POST` | `/raft/request-vote` | Raft `RequestVote` RPC |
| `POST` | `/raft/append-entries` | Raft `AppendEntries` RPC |
| `GET` | `/healthz` | Health check |
| `GET` | `/readyz` | Readiness check |
| `GET` | `/metrics` | Operational metrics |

## Development

Run tests directly with:

```sh
go test -v -race ./...
```
