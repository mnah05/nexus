package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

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

// observeTerm steps down for a higher term or the current leader and releases displaced clients.
func (n *Node) observeTerm(term uint64, leader string) error {
	if !n.Ready() {
		return n.ctx.Err()
	}
	if term == 0 || term < n.currentTerm || term == n.currentTerm && leader == "" {
		return nil
	}
	if n.role == Leader {
		for _, done := range n.waiters {
			close(done)
		}
		clear(n.waiters)
		if leader == "" {
			n.resetDeadline()
		}
	}
	n.role, n.leaderID = Follower, leader
	if term == n.currentTerm {
		return nil
	}
	n.currentTerm, n.votedFor = term, ""
	return n.persist(n.commitIndex)
}

// resetDeadline chooses a fresh election timeout under mu.
func (n *Node) resetDeadline() {
	timeout := n.ElectionMinTime
	if spread := n.ElectionMaxTime - timeout; spread > 0 {
		timeout += rand.N(spread)
	}
	n.deadline = time.Now().Add(timeout)
}

// run checks randomized election deadlines and sends periodic heartbeats on one ticker.
func (n *Node) run() {
	// Several ticks per heartbeat keep randomized elections spread out.
	ticker := time.NewTicker(max(time.Millisecond, n.HeartbeatInterval/5))
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case now := <-ticker.C:
			n.mu.Lock()
			due := !now.Before(n.deadline)
			leader := n.role == Leader
			if due && leader {
				n.deadline = now.Add(n.HeartbeatInterval)
				n.replicate()
			}
			n.mu.Unlock()
			if due && !leader {
				n.startElection(now)
			}
		}
	}
}

// startElection persists a self-vote and replicates a current-term no-op after a majority.
func (n *Node) startElection(now time.Time) {
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.Ready() || n.role == Leader || now.Before(n.deadline) {
		return
	}
	if n.currentTerm == ^uint64(0) {
		n.failLocked(errors.New("raft: term exhausted"))
		return
	}
	n.currentTerm++
	n.role, n.leaderID, n.votedFor = Candidate, "", n.membership.ID
	n.resetDeadline()
	if n.persist(n.commitIndex) != nil {
		return
	}

	// Each configured voter gets one request. Count our own vote first.
	votes := 0
	countVote := func() {
		votes++
		if votes < n.membership.quorum() {
			return
		}
		next := n.lastIndex() + 1
		if n.persist(n.commitIndex, Entry{Idx: next, Term: n.currentTerm, Op: OpNoop}) != nil {
			return
		}
		n.role, n.leaderID = Leader, n.membership.ID
		size := len(n.membership.Peers)
		n.nextIndex, n.matchIndex = make([]uint64, size), make([]uint64, size)
		n.contact, n.sending = make([]time.Time, size), make([]bool, size)
		for i := range n.nextIndex {
			n.nextIndex[i] = next
		}
		n.deadline = time.Now().Add(n.HeartbeatInterval)
		n.replicate()
	}
	countVote()
	if n.role != Candidate {
		return
	}
	args := VoteArgs{
		ClusterID: n.membership.ClusterID, Term: n.currentTerm, CandidateID: n.membership.ID,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(),
	}
	for _, peer := range n.membership.Peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.RequestTimeout)
			defer cancel()
			reply, err := n.transport.RequestVote(ctx, peer, args)
			if err != nil || reply.VoterID != peer || reply.ClusterID != args.ClusterID {
				return
			}
			n.serial.Lock()
			defer n.serial.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.observeTerm(reply.Term, "") != nil || n.role != Candidate || n.currentTerm != args.Term {
				return
			}
			if reply.Term == args.Term && reply.VoteGranted {
				countVote()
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
	n.resetDeadline()
	r.VoteGranted = true
	return r, nil
}
