package raft

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type ApplyStore interface {
	ApplyRaft(op string, idx, term uint64, key, val string) error
}

type PersistentStore interface {
	ApplyStore
	LastIdx() uint64
	LastTerm() uint64
	ValidateHistory([]Entry) error
	List() map[string]string
}

type Node struct {
	mu sync.Mutex

	id        string
	peers     []string
	clusterID string

	currTerm    uint64
	votedFor    string
	log         []Entry
	commitIndex uint64

	role        Role
	leaderID    string
	lastApplied uint64

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	electionDeadline  time.Time
	heartbeatInterval time.Duration

	store     PersistentStore
	transport NodeTransport
	statePath string

	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
	votesReceived map[string]bool
	replicating   map[string]bool
	startOnce     sync.Once
	fatalErr      error
}
type Config struct {
	ID        string
	ClusterID string
	Peers     []string
	StatePath string
}

func OpenNode(
	cfg Config,
	store PersistentStore,
	transport NodeTransport,
) (*Node, error) {
	if cfg.ID == "" ||
		cfg.ClusterID == "" ||
		cfg.StatePath == "" {
		return nil, fmt.Errorf("invalid raft configuration")
	}

	if store == nil || transport == nil {
		return nil, fmt.Errorf("missing raft dependencies")
	}

	// Reject duplicate peers and our own ID.
	seen := map[string]bool{cfg.ID: true}

	for _, peer := range cfg.Peers {
		if peer == "" || seen[peer] {
			return nil, fmt.Errorf("invalid peer: %q", peer)
		}
		seen[peer] = true
	}

	ctx, cancel := context.WithCancel(context.Background())

	n := &Node{
		id:                cfg.ID,
		clusterID:         cfg.ClusterID,
		peers:             append([]string(nil), cfg.Peers...),
		statePath:         cfg.StatePath,
		role:              Follower,
		store:             store,
		transport:         transport,
		heartbeatInterval: 50 * time.Millisecond,

		nextIndex:     make(map[string]uint64),
		matchIndex:    make(map[string]uint64),
		votesReceived: make(map[string]bool),
		replicating:   make(map[string]bool),

		ctx:    ctx,
		cancel: cancel,
	}

	if err := n.restore(); err != nil {
		cancel()
		return nil, err
	}

	n.resetElectionTimer()

	return n, nil
}

// Caller must hold n.mu when the node is running.
func (n *Node) applyCommitted() error {
	for n.lastApplied < n.commitIndex {
		entry := n.log[n.lastApplied]

		err := n.store.ApplyRaft(
			string(entry.Op),
			entry.Idx,
			entry.Term,
			entry.Key,
			entry.Val,
		)

		if err != nil {
			return err
		}

		n.lastApplied = entry.Idx
	}

	return nil
}

// Caller must hold n.mu.
func (n *Node) failLocked(err error) {
	n.fatalErr = err
	n.role = Follower
	n.leaderID = ""
	n.cancel()
}

func (n *Node) run() {
	defer n.wg.Done()

	electionTicker := time.NewTicker(10 * time.Millisecond)
	defer electionTicker.Stop()

	heartbeatTicker := time.NewTicker(n.heartbeatInterval)
	defer heartbeatTicker.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return

		case <-electionTicker.C:
			n.mu.Lock()

			shouldElect := n.role != Leader &&
				!time.Now().Before(n.electionDeadline)

			n.mu.Unlock()

			if shouldElect {
				n.startElection()
			}

		case <-heartbeatTicker.C:
			n.sendHeartbeats()
		}
	}
}

func (n *Node) Start() {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.ctx.Err() != nil {
		return
	}

	n.startOnce.Do(func() {
		n.wg.Add(1)
		go n.run()
	})
}

func (n *Node) Stop() {
	n.mu.Lock()
	n.cancel()
	n.mu.Unlock()

	n.wg.Wait()
}

func (n *Node) Close() {
	n.Stop()
}

func (n *Node) Drain() {
	n.mu.Lock()
	defer n.mu.Unlock()

	n.cancel()
}

func (n *Node) Ready() bool {
	n.mu.Lock()
	defer n.mu.Unlock()

	return n.fatalErr == nil && n.ctx.Err() == nil
}

type Status struct {
	ID           string
	Role         Role
	Term         uint64
	LeaderID     string
	Peers        []string
	ClusterID    string
	Writable     bool
	LastIndex    uint64
	CommitIndex  uint64
	AppliedIndex uint64
	AppliedTerm  uint64
}

func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()

	return Status{
		ID:        n.id,
		Role:      n.role,
		Term:      n.currTerm,
		LeaderID:  n.leaderID,
		Peers:     append([]string(nil), n.peers...),
		ClusterID: n.clusterID,

		Writable: n.role == Leader &&
			n.fatalErr == nil &&
			n.ctx.Err() == nil,

		LastIndex:    n.lastLogIndex(),
		CommitIndex:  n.commitIndex,
		AppliedIndex: n.lastApplied,
		AppliedTerm:  n.termAt(n.lastApplied),
	}
}
