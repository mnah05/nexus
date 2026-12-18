// Package raft implements leader election, log replication, and durable state
// storage for Nexus. It does not interpret key-value payloads or serve HTTP
// directly.
package raft

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

var (
	// ErrNotLeader is returned when a client submits a mutation to a follower.
	ErrNotLeader = errors.New("raft: not leader")
	// ErrNoQuorum is returned when an entry could not be replicated to a majority.
	ErrNoQuorum = errors.New("raft: quorum unavailable")
)

// Role is the role a node currently plays in the cluster.
type Role int

const (
	// Follower passively replicates entries from the current leader.
	Follower Role = iota
	// Candidate is actively campaigning for votes in a new term.
	Candidate
	// Leader accepts client writes and replicates them to a majority.
	Leader
)

// String implements fmt.Stringer for logging.
func (s Role) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Config holds a node's identity and timing parameters. Election timeouts
// are spread across a range so followers do not all campaign at the same time.
type Config struct {
	ID                string
	Peers             []string
	ElectionMaxTime   time.Duration
	ElectionMinTime   time.Duration
	HeartbeatInterval time.Duration // must stay well below ElectionMinTime
	RequestTimeout    time.Duration
	Log               *slog.Logger
}

// DefaultConfig returns a Config with local-demo timings.
func DefaultConfig(id string, peers []string) *Config {
	return &Config{
		ID:                id,
		Peers:             peers,
		ElectionMaxTime:   500 * time.Millisecond,
		ElectionMinTime:   300 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
		RequestTimeout:    100 * time.Millisecond,
		Log:               slog.Default(),
	}
}

// VoteArgs is the RequestVote payload a candidate sends to each peer.
// LastLogIndex and LastLogTerm let a voter reject a candidate whose log is behind.
type VoteArgs struct {
	ClusterID    string `json:"cluster_id"`
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// VoteReply is a peer's response to VoteArgs. A higher Term means the
// candidate is stale and must step down.
type VoteReply struct {
	ClusterID   string `json:"cluster_id"`
	VoterID     string `json:"voter_id"`
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// AppendArgs is sent by the leader for heartbeats and log replication. An empty
// Entries slice is a heartbeat. PrevLogIndex/PrevLogTerm let the follower verify
// that its log matches the leader's right before the new entries.
type AppendArgs struct {
	ClusterID    string  `json:"cluster_id"`
	Term         uint64  `json:"term"`
	LeaderID     string  `json:"leader_id"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit"`
}

// AppendReply is a follower's response to AppendArgs.
type AppendReply struct {
	ClusterID     string `json:"cluster_id"`
	VoterID       string `json:"voter_id"`
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
}

// NodeTransport sends Raft RPCs to peers. Implemented over HTTP in production
// and in-memory in tests.
type NodeTransport interface {
	RequestVote(ctx context.Context, addr string, args VoteArgs) (VoteReply, error)
	AppendEntries(ctx context.Context, addr string, args AppendArgs) (AppendReply, error)
}

// OpType identifies a replicated key/value mutation.
type OpType string

const (
	OpSet  OpType = "SET"
	OpDel  OpType = "DEL"
	OpNoop OpType = "NOOP"
)

// Entry is the replicated command stored in the Raft log.
type Entry struct {
	Idx  uint64
	Op   OpType
	Term uint64
	Key  string
	Val  string
}

// Node is a Raft consensus participant that replicates log entries and
// applies committed commands to a PersistentStore.
// serial orders term, vote, log and commit changes. Always take it before
// mu. Drop mu during storage I/O so status, heartbeats and apply can progress.
type Node struct {
	Config     *Config
	membership Membership
	store      PersistentStore
	transport  NodeTransport
	storage    *fileStorage

	serial                   sync.Mutex
	mu                       sync.Mutex
	running                  bool
	draining                 bool
	role                     Role
	currentTerm              uint64
	votedFor, leaderID       string
	lastContact              time.Time
	log                      []Entry
	commitIndex, lastApplied uint64

	// A leader owns one replication worker per peer for its term.
	nextIndex, matchIndex []uint64
	contact               []time.Time
	wake                  []chan struct{}
	changed               chan struct{}
	applyWake             chan struct{}
	commitWake            chan struct{}
	proposals             chan proposal
	ctx                   context.Context
	cancel                context.CancelFunc
	wg                    sync.WaitGroup
}

// lastIndex and lastTerm require mu. Index zero is an in-memory sentinel.
func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }
func (n *Node) lastTerm() uint64  { return n.log[n.lastIndex()].Term }

// Status is a point-in-time snapshot of a Raft node's state.
type Status struct {
	ID                                                string
	Role                                              Role
	Term                                              uint64
	LeaderID                                          string
	Peers                                             []string
	ClusterID                                         string
	LastIndex, CommitIndex, AppliedIndex, AppliedTerm uint64
	Writable                                          bool
}
