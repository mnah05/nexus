package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Run starts the node's background election loop and records initial contact
// so a freshly started node waits a full election timeout before campaigning.
func (n *Node) Run() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running || !n.Ready() {
		return
	}
	n.running = true
	n.lastContact = time.Now()
	n.wg.Go(n.electionLoop)
	n.wg.Go(n.proposalLoop)
}

// electionLoop [FOLLOWER/CANDIDATE] runs for the lifetime of the node, waiting
// a randomized timeout between ElectionMinTime and ElectionMaxTime before
// checking whether to start an election. Randomization prevents followers from
// campaigning together.
func (n *Node) electionLoop() {
	for {
		timeout := n.Config.ElectionMinTime
		if spread := n.Config.ElectionMaxTime - timeout; spread > 0 {
			timeout += rand.N(spread)
		}
		select {
		case <-n.ctx.Done():
			return
		case <-time.After(timeout):
		}
		n.startElection(timeout)
	}
}

// startElection [FOLLOWER -> CANDIDATE -> LEADER] begins a new term if the
// node is not already Leader and has not heard from a valid leader within
// timeout. It votes for itself, persists HardState, fans out RequestVote RPCs,
// and on quorum transitions to Leader (spawning peer replicators and appending
// an OpNoop barrier entry).
func (n *Node) startElection(timeout time.Duration) {
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.Ready() || n.role == Leader || time.Since(n.lastContact) < timeout {
		return
	}
	if n.currentTerm == ^uint64(0) {
		n.failLocked(errors.New("raft: term exhausted"))
		return
	}
	n.currentTerm++
	n.role, n.leaderID, n.votedFor = Candidate, "", n.membership.ID
	n.lastContact = time.Now()
	if n.saveLocked(n.commitIndex) != nil {
		return
	}

	becomeLeader := func() {
		n.role, n.leaderID = Leader, n.membership.ID
		size := len(n.membership.Peers)
		n.nextIndex, n.matchIndex = make([]uint64, size), make([]uint64, size)
		n.contact = make([]time.Time, size)
		n.wake = make([]chan struct{}, size)
		term := n.currentTerm
		for i := range n.membership.Peers {
			wake := make(chan struct{}, 1)
			n.wake[i] = wake
			n.nextIndex[i] = n.lastIndex() + 1
			n.wg.Go(func() { n.replicator(i, term, wake) })
		}
		n.appendLeaderLocked([]Entry{{Op: OpNoop, Term: term}})
	}

	votes := map[string]bool{n.membership.ID: true}
	if len(votes) >= n.membership.quorum() {
		becomeLeader()
		return
	}
	last := n.lastIndex()
	args := VoteArgs{ClusterID: n.membership.ClusterID, Term: n.currentTerm, CandidateID: n.membership.ID, LastLogIndex: last, LastLogTerm: n.lastTerm()}
	for _, peer := range n.membership.Peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.Config.RequestTimeout)
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil || reply.VoterID != peer || reply.ClusterID != args.ClusterID {
				return
			}
			n.serial.Lock()
			defer n.serial.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.observeTermLocked(reply.Term) != nil || !reply.VoteGranted || reply.Term != args.Term || n.currentTerm != args.Term || n.role != Candidate {
				return
			}
			votes[peer] = true
			if len(votes) >= n.membership.quorum() {
				becomeLeader()
			}
		})
	}
}

// RequestVote [ALL ROLES -> FOLLOWER] handles an incoming RequestVote RPC from
// a candidate. It steps down on a higher term, verifies the candidate has not
// been outvoted this term and has a log at least as up-to-date as ours,
// persists the vote to HardState, and resets the election timer.
func (n *Node) RequestVote(ctx context.Context, a VoteArgs) (VoteReply, error) {
	if !n.membership.accepts(a.CandidateID, a.ClusterID) {
		return VoteReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	if err := ctx.Err(); err != nil {
		return VoteReply{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.observeTermLocked(a.Term); err != nil {
		return VoteReply{}, err
	}
	r := VoteReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	// Reject stale terms or if we already voted for a different candidate this term.
	if a.Term == 0 || a.Term < n.currentTerm || (n.votedFor != "" && n.votedFor != a.CandidateID) {
		return r, nil
	}
	// Reject if the candidate's log is less up-to-date than ours.
	last := n.lastIndex()
	if a.LastLogTerm < n.lastTerm() || (a.LastLogTerm == n.lastTerm() && a.LastLogIndex < last) {
		return r, nil
	}
	// Persist the vote to HardState before granting it so a restart cannot double-vote.
	if n.votedFor == "" {
		n.votedFor = a.CandidateID
		if err := n.saveLocked(n.commitIndex); err != nil {
			return r, err
		}
	}
	n.lastContact = time.Now()
	r.VoteGranted = true
	return r, nil
}
