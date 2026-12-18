# Raft Consensus & Cluster Roadmap

This roadmap tracks the design and milestone delivery for Raft consensus, durability, and replication in Nexus KV.

---

## Milestone Status Overview

- [x] **Milestone 1: KV lifecycle and recovery**
  - [x] Monotonic indices across WAL truncations and snapshots.
  - [x] Snapshot serialization outside the KV mutation lock and temporary-file replacement.
  - [x] Monotonic recovery preserving WAL next index across node restarts.
  - [x] JSON standardized endpoints, input sanitization, and structured logging.

- [x] **Milestone 2: Raft Leader Election Engine**
  - [x] `Role` roles: Follower, Candidate, Leader.
  - [x] Randomized election timer (300–500 ms) with background goroutine.
  - [x] Candidate election flow with parallel `RequestVote` RPC broadcasts.
  - [x] Quorum calculation ($\ge \lfloor N/2 \rfloor + 1$) for election victory.
  - [x] Immediate step-down to Follower upon seeing any higher term.
  - [x] Heartbeats every 100 ms reset each receiving follower’s election timer.

- [x] **Milestone 3: Primary-Read Replica Routing & Log Replication**
  - [x] Followers reject mutations with HTTP `403 Forbidden` and return current leader's address.
  - [x] Reads (`GET /get`, `GET /list`) served by both Leader and Read Replicas.
  - [x] Leader replicates mutations (`POST /set`, `POST /del`) inside `AppendArgs.Entries`.
  - [x] Followers sync entries to their Raft log before acknowledging them. They update the KV WAL and map when they learn of commitment.
  - [x] Automated failover when leader crashes; revived leader steps down cleanly.
  - [x] Leader mutations wait for a majority AppendEntries acknowledgement before being committed and applied.

- [x] **Milestone 4: Embedded Web Dashboard & Tooling**
  - [x] Embedded Vanilla HTML/CSS/JS Single Page Application via `embed.FS`.
  - [x] Live 3-node cluster topology visualizer with real-time roles, terms, and ping latencies.
  - [x] Interactive Key-Value explorer (search, live table, insert form, delete).
  - [x] Raft failover and write-rejection demonstration playground.
  - [x] Comprehensive `Makefile` for single-command cluster management.

- [x] **Milestone 5 — Raft persistence and crash recovery**
  - [x] Sync terms and votes before election messages and replies.
  - [x] Sync replicated entries before acknowledging them.
  - [x] Recover the committed prefix across KV snapshots and restarts.
  - [x] Test failed writes, interrupted appends and three-node restart.

## Future Enhancements

- Compact the Raft log using a snapshot with the last included index and term.
- Implement `InstallSnapshot` for followers that need history the leader has compacted.
- Add dynamic membership through joint consensus.
