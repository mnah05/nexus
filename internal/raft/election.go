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
	if !n.Ready() || n.state == Leader || time.Since(n.lastContact) < timeout {
		return
	}
	if n.currTerm == ^uint64(0) {
		n.failLocked(errors.New("raft: term exhausted"))
		return
	}
	n.currTerm++
	n.state, n.leaderID, n.votedFor = Candidate, "", n.membership.ID
	n.lastContact = time.Now()
	if n.saveLocked(n.commitIndex) != nil {
		return
	}

	becomeLeader := func() {
		n.state, n.leaderID = Leader, n.membership.ID
		n.progress = make(map[string]*progress)
		term := n.currTerm
		for _, peer := range n.membership.Peers {
			p := &progress{wake: make(chan struct{}, 1), next: uint64(len(n.logEntries)) + 1}
			n.progress[peer] = p
			n.wg.Go(func() { n.replicator(peer, term, p) })
		}
		n.appendLeaderLocked([]WALEntry{{Op: OpNoop, Term: term}})
	}

	votes := map[string]bool{n.membership.ID: true}
	if len(votes) >= n.membership.quorum() {
		becomeLeader()
		return
	}
	last := uint64(len(n.logEntries))
	args := RequestArgs{ClusterID: n.membership.ClusterID, Term: n.currTerm, CandidateID: n.membership.ID, LastLogIndex: last, LastLogTerm: n.termAt(last)}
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
			if n.observeTermLocked(reply.Term) != nil || !reply.VoteGranted || reply.Term != args.Term || n.currTerm != args.Term || n.state != Candidate {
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
func (n *Node) RequestVote(ctx context.Context, a RequestArgs) (RequestReply, error) {
	if !n.membership.accepts(a.CandidateID, a.ClusterID) {
		return RequestReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	if err := ctx.Err(); err != nil {
		return RequestReply{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := n.observeTermLocked(a.Term); err != nil {
		return RequestReply{}, err
	}
	r := RequestReply{Term: n.currTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	// Reject stale terms or if we already voted for a different candidate this term.
	if a.Term == 0 || a.Term < n.currTerm || (n.votedFor != "" && n.votedFor != a.CandidateID) {
		return r, nil
	}
	// Reject if the candidate's log is less up-to-date than ours.
	last := uint64(len(n.logEntries))
	if a.LastLogTerm < n.termAt(last) || (a.LastLogTerm == n.termAt(last) && a.LastLogIndex < last) {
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
