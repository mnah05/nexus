package raft

import (
	"context"
	"fmt"
	"math/rand"
	"time"
)

const (
	minElectionTimeout = 300 * time.Millisecond
	maxElectionTimeout = 600 * time.Millisecond
	rpcTimeout         = 150 * time.Millisecond
)

// resetElectionTimer sets a randomized election deadline.
// Randomization reduces the chances of simultaneous elections.
// Caller must hold n.mu.
func (n *Node) resetElectionTimer() {
	timeout := minElectionTimeout +
		time.Duration(rand.Int63n(
			int64(maxElectionTimeout-minElectionTimeout),
		))

	n.electionDeadline = time.Now().Add(timeout)
}

// lastLogIndex returns the index of the last log entry.
// Raft indexes start at 1. An empty log has index 0.
// Caller must hold n.mu.
func (n *Node) lastLogIndex() uint64 {
	return uint64(len(n.log))
}

// lastLogTerm returns the term of the last log entry.
// Caller must hold n.mu.
func (n *Node) lastLogTerm() uint64 {
	if len(n.log) == 0 {
		return 0
	}

	return n.log[len(n.log)-1].Term
}

// becomeFollower transitions the node into a follower.
// A higher term invalidates the vote from the previous term.
// Caller must hold n.mu.
func (n *Node) becomeFollower(term uint64) error {
	if term > n.currTerm {
		n.currTerm = term
		n.votedFor = ""

		// Persist the new term before continuing.
		if err := n.persist(); err != nil {
			n.failLocked(err)
			return err
		}
	}

	n.role = Follower
	n.leaderID = ""
	n.votesReceived = make(map[string]bool)

	return nil
}

// RequestVote handles an incoming vote request from a candidate.
func (n *Node) RequestVote(args VoteArgs) (VoteReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := VoteReply{
		ClusterID: n.clusterID,
		VoterID:   n.id,
		Term:      n.currTerm,
	}

	// Do not participate if the node has failed or stopped.
	if n.fatalErr != nil {
		return reply, n.fatalErr
	}

	if n.ctx.Err() != nil {
		return reply, n.ctx.Err()
	}

	// Reject candidates that do not belong to our cluster or ourselves.
	if args.ClusterID != n.clusterID ||
		!n.isMember(args.CandidateID) ||
		args.CandidateID == n.id {
		return reply, fmt.Errorf("invalid candidate")
	}

	// Reject candidates from older terms.
	if args.Term < n.currTerm {
		return reply, nil
	}

	// A higher term forces us to become a follower.
	if args.Term > n.currTerm {
		if err := n.becomeFollower(args.Term); err != nil {
			return reply, err
		}
	}

	reply.Term = n.currTerm

	// A node can vote for only one candidate per term.
	canVote := n.votedFor == "" ||
		n.votedFor == args.CandidateID

	// Compare the last log term first, then the log index.
	// The candidate must have a log at least as recent as ours.
	upToDate :=
		args.LastLogTerm > n.lastLogTerm() ||
			(args.LastLogTerm == n.lastLogTerm() &&
				args.LastLogIndex >= n.lastLogIndex())

	if canVote && upToDate {
		n.votedFor = args.CandidateID

		// Persist the vote BEFORE acknowledging it.
		// Otherwise, a restart could allow us to vote twice.
		if err := n.persist(); err != nil {
			n.failLocked(err)
			return reply, err
		}

		n.resetElectionTimer()
		reply.VoteGranted = true
	}

	return reply, nil
}

// startElection begins a new election when the election
// deadline expires.
func (n *Node) startElection() {
	n.mu.Lock()

	// Leaders and stopped nodes cannot start elections.
	// Recheck the deadline in case a heartbeat arrived.
	if n.ctx.Err() != nil ||
		n.role == Leader ||
		time.Now().Before(n.electionDeadline) {
		n.mu.Unlock()
		return
	}

	// Become a candidate and enter a new term.
	n.role = Candidate
	n.currTerm++
	n.votedFor = n.id
	n.leaderID = ""

	// Every candidate begins by voting for itself.
	n.votesReceived = map[string]bool{
		n.id: true,
	}

	n.resetElectionTimer()

	// Persist the new term and self-vote before sending RPCs.
	if err := n.persist(); err != nil {
		n.failLocked(err)
		n.mu.Unlock()
		return
	}

	args := VoteArgs{
		ClusterID:    n.clusterID,
		Term:         n.currTerm,
		CandidateID:  n.id,
		LastLogIndex: n.lastLogIndex(),
		LastLogTerm:  n.lastLogTerm(),
	}

	// A single-node cluster already has a majority.
	if len(n.votesReceived) >= n.majority() {
		n.becomeLeader()
		n.mu.Unlock()
		return
	}

	// Register workers before releasing the mutex.
	n.wg.Add(len(n.peers))

	n.mu.Unlock()

	// Send vote requests concurrently.
	// Never hold the mutex during network operations.
	for _, peer := range n.peers {
		go func(peer string) {
			defer n.wg.Done()

			n.requestVoteFromPeer(peer, args)
		}(peer)
	}
}

// requestVoteFromPeer sends a RequestVote RPC and processes
// the response from an individual peer.
func (n *Node) requestVoteFromPeer(peer string, args VoteArgs) {
	ctx, cancel := context.WithTimeout(n.ctx, rpcTimeout)
	defer cancel()

	reply, err := n.transport.RequestVote(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.ctx.Err() != nil {
		return
	}

	// Verify the identity of the responding node.
	if reply.ClusterID != n.clusterID ||
		reply.VoterID != peer {
		return
	}

	// Discovering a higher term forces us to step down,
	// even if we have already become the leader.
	if reply.Term > n.currTerm {
		if err := n.becomeFollower(reply.Term); err != nil {
			return
		}

		return
	}

	// Ignore delayed responses from previous elections.
	if n.role != Candidate ||
		n.currTerm != args.Term ||
		reply.Term != n.currTerm {
		return
	}

	if !reply.VoteGranted {
		return
	}

	// A map prevents counting the same peer's vote twice.
	n.votesReceived[peer] = true

	// Become leader once a majority has voted for us.
	if len(n.votesReceived) >= n.majority() {
		n.becomeLeader()
	}
}

// becomeLeader transitions a successful candidate into a leader
// and initializes the log replication state.
// Caller must hold n.mu.
func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.id

	n.nextIndex = make(map[string]uint64)
	n.matchIndex = make(map[string]uint64)

	lastIndex := n.lastLogIndex()

	// Initialize replication state for every follower.
	for _, peer := range n.peers {
		n.nextIndex[peer] = lastIndex + 1
		n.matchIndex[peer] = 0
	}

	// Append a NOOP entry in the current term.
	// Once committed, it also establishes commitment of
	// preceding entries from older terms.
	n.log = append(n.log, Entry{
		Idx:  lastIndex + 1,
		Term: n.currTerm,
		Op:   OpNoop,
	})

	// Persist the entry before replicating it.
	if err := n.persist(); err != nil {
		n.failLocked(err)
		return
	}

	n.advanceCommitIndex()
}
