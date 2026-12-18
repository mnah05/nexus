// Package raft implements leader election, log replication, and durable state
// storage for Nexus. It does not interpret key-value payloads or serve HTTP
// directly.
package raft

import (
	"context"
	"errors"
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

// DefaultRequestTimeout bounds each peer RPC in the local deployment.
const DefaultRequestTimeout = 100 * time.Millisecond

// Node is a Raft consensus participant that replicates log entries and
// applies committed commands to a PersistentStore.
// serial orders term, vote, log and commit changes. Always take it before
// mu. Drop mu during storage I/O so status, heartbeats and apply can progress.
type Node struct {
	// Set timings before starting timers or serving peer traffic.
	ElectionMinTime, ElectionMaxTime  time.Duration
	HeartbeatInterval, RequestTimeout time.Duration

	membership Membership
	store      ApplyStore
	transport  NodeTransport
	storage    *fileStorage

	serial                   sync.Mutex
	mu                       sync.Mutex
	running, draining        bool
	role                     Role
	currentTerm              uint64
	votedFor, leaderID       string
	deadline                 time.Time
	log                      []Entry
	commitIndex, lastApplied uint64

	// These slices share the order of membership.Peers for the current leader term.
	nextIndex, matchIndex []uint64
	contact               []time.Time
	sending               []bool

	applyWake, commitWake chan struct{}
	submissions           chan func()
	waiters               map[uint64]chan uint64
	ctx                   context.Context
	cancel                context.CancelCauseFunc
	wg                    sync.WaitGroup
}
