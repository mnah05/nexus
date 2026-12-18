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
	n.wg.Go(n.advanceCommit)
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
	if n.persist(n.commitIndex) != nil {
		return
	}

	becomeLeader := func() {
		n.role, n.leaderID = Leader, n.membership.ID
		size := len(n.membership.Peers)
		n.nextIndex, n.matchIndex = make([]uint64, size), make([]uint64, size)
		n.contact = make([]time.Time, size)
		n.sending = make([]bool, size)
		for i := range n.nextIndex {
			n.nextIndex[i] = n.lastIndex() + 1
		}
		if n.persist(n.commitIndex, Entry{Idx: n.lastIndex() + 1, Term: n.currentTerm, Op: OpNoop}) != nil {
			return
		}
		n.replicate()
		term := n.currentTerm
		n.wg.Go(func() {
			tick := time.NewTicker(n.Config.HeartbeatInterval)
			defer tick.Stop()
			for {
				select {
				case <-n.ctx.Done():
					return
				case <-tick.C:
				}
				n.mu.Lock()
				if n.role != Leader || n.currentTerm != term || !n.Ready() {
					n.mu.Unlock()
					return
				}
				n.replicate()
				n.mu.Unlock()
			}
		})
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
			if n.observeTerm(reply.Term, "") != nil || !reply.VoteGranted || reply.Term != args.Term || n.currentTerm != args.Term || n.role != Candidate {
				return
			}
			votes[peer] = true
			if len(votes) >= n.membership.quorum() {
				becomeLeader()
			}
		})
	}
}

// RequestVote grants one durable vote per term to a candidate with a current log.
func (n *Node) RequestVote(ctx context.Context, a VoteArgs) (VoteReply, error) {
	if !n.membership.accepts(a.CandidateID, a.ClusterID) {
		return VoteReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return VoteReply{}, err
	}
	if err := n.observeTerm(a.Term, ""); err != nil {
		return VoteReply{}, err
	}
	r := VoteReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	fresh := a.LastLogTerm > n.lastTerm() || a.LastLogTerm == n.lastTerm() && a.LastLogIndex >= n.lastIndex()
	eligible := n.votedFor == "" || n.votedFor == a.CandidateID
	if a.Term == 0 || a.Term != n.currentTerm || !fresh || !eligible {
		return r, nil
	}
	if n.votedFor == "" {
		n.votedFor = a.CandidateID
		if err := n.persist(n.commitIndex); err != nil {
			return r, err
		}
	}
	n.lastContact = time.Now()
	r.VoteGranted = true
	return r, nil
}
