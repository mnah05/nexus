# Nexus KV

A persistent, distributed key-value store built with Go and Raft consensus. It provides leader election, replicated writes, local reads, atomic snapshots, WAL durability, and an embedded web dashboard.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the package layout and request flow.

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

The write returns `ok`, the log index `idx`, and the key and value. The read returns `{"key":"color","val":"blue"}`.

### Run a one-voter node

`make run` starts a one-voter Raft node on `:8080` using `wal.log`, `wal.log.raft`, and `wal.log.snap`. It listens on `127.0.0.1`, elects itself, commits an initial `NOOP`, and routes all writes through Raft.

### Run a three-node demo cluster

```sh
make cluster-start   # Starts demo nodes on ports 8001-8003 (NEXUS_DEMO=1)
make open-ui         # Open the cluster dashboard
make cluster-stop    # Stop the cluster
make test            # Run tests with the race detector
```

`NEXUS_DEMO=1` enables the dashboard's local `/admin/*` demo controls only for the `/tmp/nexus_cluster` 3-node layout; normal deployments omit `NEXUS_DEMO`.

### Running a multi-node cluster manually

Build the binary and start each node with its own data directory, advertised address, and peer list:

```sh
go build -o nexus-server .
mkdir -p data/node1 data/node2 data/node3

PORT=8001 ./nexus-server data/node1/wal.log localhost:8001 localhost:8002,localhost:8003
PORT=8002 ./nexus-server data/node2/wal.log localhost:8002 localhost:8001,localhost:8003
PORT=8003 ./nexus-server data/node3/wal.log localhost:8003 localhost:8001,localhost:8002
```

You can also validate a deployment manifest (a JSON array of node `host:port` addresses) with `nexus-admin`:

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
