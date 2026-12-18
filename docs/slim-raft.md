# Slim Raft refactor

## Safety net and scope

The local checkpoint is `886393f` on `refactor/slim-raft`. Its production Go files under `internal/raft` contain 1,471 lines, 55 named functions and methods, and 14 named structs. Counts include comments and blank lines, exclude tests, and count declarations at file scope. Anonymous functions, interfaces and the anonymous deployment row are excluded. Compare the same directory before and after, including all adapters.

Clients send JSON to `/set` and `/del`. A leader returns the committed index after KV application. A known follower returns a leader hint. A disconnected client can stop waiting while replication continues. Preserve HTTP and peer JSON, CLI configuration, the durable metadata, Raft log and KV files, and the offline upgrade workflow.

The proof added in `b956998` is `go test -count=1 -run '^TestThreeNodeFailover$' ./internal`. All three voters must agree on `1=2`, the leader must stop, its successor must commit `3=4`, and the restarted voter must catch up. Run the build and full tests after each phase. Finish with 50 runs under the race detector, full race tests, vet, whitespace checks and isolated server processes.

## Phase 1 inventory

Every row refers to the checkpoint. A comma groups declarations with the same disposition. The live consensus state belongs to one node. The versioned disk record, immutable configuration and read-only HTTP status have separate serialization or ownership requirements.

| Declaration | Area | Decision |
| --- | --- | --- |
| `Node` | plumbing | Keep as the sole participant for all roles |
| `WALEntry` | replication | Rename to `Entry`, preserving disk and wire fields |
| `RequestArgs`, `RequestReply` | election | Rename to `VoteArgs`, `VoteReply` |
| `AppendArgs`, `AppendReply` | replication | Keep one pair for entries and heartbeats |
| `progress` | replication | Delete and merge peer indices and contact times into slices on Node |
| `proposal` | commit/apply | Delete in favor of per-index waiters |
| `Config`, `Membership`, `Status` | plumbing | Keep timing, verified voters and external status separate from mutable state |
| `HardState`, `fileStorage` | persistence | Keep the disk schema and file handles outside the protocol |
| `httpTransport` | plumbing | Keep HTTP client adapter |
| `Deployment` (slice of anonymous rows) | plumbing | Keep manifest format |
| `Role.String`, `DefaultConfig`, `LoadDeployment` | plumbing | Keep |
| `ParseMembership`, `NewMembership`, `validAddress` | plumbing | Keep parsing and validation |
| `Membership.quorum`, `Membership.accepts` | plumbing | Keep shared election and replication rules |
| `Run` | plumbing | Keep as the idempotent start API |
| `electionLoop` | election | Merge with the periodic part of replicator into `run` |
| `startElection` | election | Keep vote processing and leader transition together, append current-term NOOP |
| `RequestVote` | election | Keep the voter handler |
| `ReplicateEntry` | replication | Replace with `Submit` and migrate all callers |
| `proposalLoop` | replication | Merge client handoff into `Submit` and commit work into `advanceCommit` |
| `appendLeaderLocked` | replication | Merge index assignment into `persist` for client and NOOP appends |
| `advanceCommitLocked` | commit/apply | Merge into `advanceCommit` |
| `replicator` | replication | Merge sends, retry and reply handling into `replicate`. Move timing into `run` |
| `AppendEntries` | replication | Keep peer receiver, sharing durable append with the leader |
| `OpenNode` | plumbing | Keep constructor and move recovery into `load` |
| `StateAt` | persistence | Keep for validating snapshots and upgrades |
| `failLocked`, `Ready`, `Drain`, `Close` | plumbing | Keep failure and shutdown handling |
| `Status` method | plumbing | Keep one consistent view |
| `IsLeader`, `LeaderID`, `Term` | plumbing | Delete redundant status getters after migrating callers |
| `termAt` | replication | Delete in favor of direct one-based indexing and `lastIndex`, `lastTerm` |
| `saveLocked`, `appendLocked`, `commitLocked` | persistence | Merge disk sequencing and publication into `persist` |
| `observeTermLocked` | election | Share step-down and durable term handling for requests and late replies |
| `signal` | plumbing | Keep coalesced wakeups |
| `notifyLocked`, `waitApplied` | commit/apply | Replace broadcasts with indexed waiter completion, including startup replay |
| `applyLoop` | commit/apply | Merge into `apply` |
| `encodeRecord`, `decodeRecord` | persistence | Keep checksum framing |
| `readOrInitHardState`, `openStorage`, `fileStorage.loadLog` | persistence | Keep disk readers behind startup load |
| `HardState.validVote`, `validEntry` | persistence | Keep validation shared with recovery |
| `fileStorage.SaveHardState`, `fileStorage.Append`, `fileStorage.TruncateFrom`, `fileStorage.Close` | persistence | Keep low-level file operations behind the single runtime writer |
| `ReadLegacy`, `WriteUpgrade` | persistence | Keep offline tooling |
| `NewHTTPTransport`, `httpTransport.post` | plumbing | Keep HTTP client and bounded JSON response handling |
| `httpTransport.RequestVote`, `httpTransport.AppendEntries` | plumbing | Keep wire adapters separate from node receivers |
| `batchSize` | replication | Keep a shared byte limit for repair and HTTP requests |

The original peer receiver already shares heartbeats and appends. The duplicate work is in the election and per-peer timers, state change notifications and disk sequencing. A local submission must never be inferred from peer-supplied fields.

### Test inventory

| Declarations | Area | Decision |
| --- | --- | --- |
| `recordingStore`, its `ApplyRaft`, `LastIdx`, `LastTerm`, `List`, `ValidateHistory` | commit/apply | Keep the independent recording and history checks |
| `fakeRPC`, its `RequestVote`, `AppendEntries`, and `ack` | plumbing | Keep the transport double |
| `await`, `openTest`, `start`, `TestMembership`, `TestCloseDrainsRaftRPCs` | plumbing | Keep |
| `TestSingleNodeElection`, `TestDuplicateAndStaleReplies`, `TestPersistentVoteAndTerm`, `TestHigherTermHeartbeatPersists` | election | Keep |
| `TestRejectSelfAsRemoteLeader`, `TestHTTPAppendRequiresEveryBatch`, `TestRepairAdvancesPerBatch`, `TestHeartbeatDuringCommitSync`, `TestPersistentSuffixAndHeartbeat` | replication | Keep |
| `TestCommitBeforeApplyRecovery`, `TestCancelDuringCommitSync`, `TestPendingProposalSurvivesLostQuorum` | commit/apply | Keep |
| `TestCorruptionAndTornTail`, `TestFailedDiskWriteStopsVotingAndReplication` | persistence | Keep |

## Execution and rollback

Work in order through types, persistence, receivers, leader replication, apply, elections and final verification. Each phase gets a commit after tests pass. To investigate a regression, compare against the preceding commit in a separate checkout using disposable data. The refactor requires no file conversion. Stop all writers and back up KV and Raft files together before switching binaries.
