# Nexus KV

A persistent, distributed key-value store built with Go and Raft consensus. It provides leader election, replicated writes, read replicas, atomic snapshots, WAL durability, and an embedded web dashboard.

## Demo

[Watch the Nexus demo video on Vimeo](https://vimeo.com/1224922983?share=copy&fl=sv&fe=ci)

## Quick Start

```sh
make run
```

In another terminal, write and read one key:

```sh
curl -s -X POST localhost:8080/set -H 'Content-Type: application/json' -d '{"key":"color","val":"blue"}'
curl -s 'localhost:8080/get?key=color'
```

The write returns `ok`, the log index `idx`, and the key and value. The read returns `{"key":"color","val":"blue"}`. [Follow this request through the code](docs/how-it-works.md).

### Run a three-node cluster

```sh
make cluster-start   # Start a 3-node cluster on ports 8001-8003
make open-ui         # Open the cluster dashboard
make cluster-stop    # Stop the cluster
make test             # Run tests with the race detector
```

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
