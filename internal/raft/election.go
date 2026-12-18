package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// VoteArgs is the RequestVote RPC payload.
// Log index and term are used to reject candidates with outdated logs.
type VoteArgs struct {
	ClusterID    string `json:"cluster_id"`
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// VoteReply contains a peer's voting decision.
// A higher term forces the candidate to step down.
type VoteReply struct {
	ClusterID   string `json:"cluster_id"`
	VoterID     string `json:"voter_id"`
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// observeTerm handles leadership transitions when a higher term
// or a leader in the current term is observed.
// Caller must hold serial and mu.
func (n *Node) observeTerm(term uint64, leader string) error {
	if !n.Ready() {
		return n.ctx.Err()
	}

	// Ignore stale terms and same-term observations without a leader.
	if term == 0 || term < n.currentTerm || term == n.currentTerm && leader == "" {
		return nil
	}

	if n.role == Leader {
		// Release pending clients on leadership loss.
		// Their operations may still be committed by a future leader.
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

	// A higher term invalidates the previous vote.
	// Persist both changes to preserve election safety across crashes.
	n.currentTerm, n.votedFor = term, ""
	return n.persist(n.commitIndex)
}

// resetDeadline randomizes the election timeout to reduce split votes.
// Caller must hold mu.
func (n *Node) resetDeadline() {
	timeout := n.ElectionMinTime
	if spread := n.ElectionMaxTime - timeout; spread > 0 {
		timeout += rand.N(spread)
	}
	n.deadline = time.Now().Add(timeout)
}

// run drives elections and periodic replication until node shutdown.
// Leaders use deadline for heartbeats; followers and candidates use it
// for election timeouts.
func (n *Node) run() {
	// Check deadlines more frequently than the heartbeat interval.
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

			// startElection acquires its own locks.
			n.mu.Unlock()

			if due && !leader {
				n.startElection(now)
			}
		}
	}
}

// startElection advances the term, persists a self-vote and requests
// votes concurrently. A majority promotes the candidate to leader.
func (n *Node) startElection(now time.Time) {
	// serial prevents competing state changes during disk I/O.
	// persist temporarily releases mu while retaining serial.
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()

	// Recheck after locking: a heartbeat or role change may have
	// occurred since run observed the expired deadline.
	if !n.Ready() || n.role == Leader || now.Before(n.deadline) {
		return
	}

	// Prevent term overflow, which would violate monotonicity.
	if n.currentTerm == ^uint64(0) {
		n.failLocked(errors.New("raft: term exhausted"))
		return
	}

	n.currentTerm++
	n.role, n.leaderID, n.votedFor = Candidate, "", n.membership.ID
	n.resetDeadline()

	// Persist the term and self-vote before sending RPCs.
	// A restart must not allow another vote in the same term.
	if n.persist(n.commitIndex) != nil {
		return
	}

	// Vote counter is shared by response goroutines and protected
	// by serial and mu.
	votes := 0
	countVote := func() {
		votes++
		if votes < n.membership.quorum() {
			return
		}

		// Append a current-term no-op before assuming leadership.
		// Once committed, it also commits preceding log entries.
		next := n.lastIndex() + 1
		if n.persist(n.commitIndex, Entry{Idx: next, Term: n.currentTerm, Op: OpNoop}) != nil {
			return
		}

		n.role, n.leaderID = Leader, n.membership.ID
		size := len(n.membership.Peers)

		// Initialize per-peer replication state.
		// nextIndex: next entry to send.
		// matchIndex: highest confirmed replicated entry.
		// contact: peer communication timestamp.
		// sending: replication request in progress.
		n.nextIndex, n.matchIndex = make([]uint64, size), make([]uint64, size)
		n.contact, n.sending = make([]time.Time, size), make([]bool, size)

		// Begin replication from the newly appended no-op.
		for i := range n.nextIndex {
			n.nextIndex[i] = next
		}

		n.deadline = time.Now().Add(n.HeartbeatInterval)
		n.replicate()
	}

	// Count our own vote first. This also supports single-node clusters.
	countVote()
	if n.role != Candidate {
		return
	}

	// Capture election state so delayed responses can be identified.
	args := VoteArgs{
		ClusterID: n.membership.ClusterID, Term: n.currentTerm, CandidateID: n.membership.ID,
		LastLogIndex: n.lastIndex(), LastLogTerm: n.lastTerm(),
	}

	// Request one vote from each peer concurrently.
	for _, peer := range n.membership.Peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.RequestTimeout)
			defer cancel()

			reply, err := n.transport.RequestVote(ctx, peer, args)

			// Reject failed requests and unexpected peer identities.
			if err != nil || reply.VoterID != peer || reply.ClusterID != args.ClusterID {
				return
			}

			n.serial.Lock()
			defer n.serial.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()

			// Observe higher terms even if this election is obsolete.
			// Only count votes while still a candidate in the original term.
			if n.observeTerm(reply.Term, "") != nil || n.role != Candidate || n.currentTerm != args.Term {
				return
			}

			if reply.Term == args.Term && reply.VoteGranted {
				countVote()
			}
		})
	}
}

// RequestVote handles incoming election RPCs.
// Grants at most one distinct candidate a durable vote per term,
// provided the candidate's log is at least as up to date as ours.
func (n *Node) RequestVote(ctx context.Context, a VoteArgs) (VoteReply, error) {
	// Reject candidates outside the configured cluster.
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

	// Adopt and persist a higher term before evaluating the vote.
	if err := n.observeTerm(a.Term, ""); err != nil {
		return VoteReply{}, err
	}

	r := VoteReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}

	// Raft compares the last log term first, then the last log index.
	// This restriction helps preserve committed entries across elections.
	fresh := a.LastLogTerm > n.lastTerm() || a.LastLogTerm == n.lastTerm() && a.LastLogIndex >= n.lastIndex()

	// Allow repeated requests from the same candidate, but never
	// grant votes to different candidates within the same term.
	eligible := n.votedFor == "" || n.votedFor == a.CandidateID

	if a.Term == 0 || a.Term != n.currentTerm || !fresh || !eligible {
		return r, nil
	}

	// Make the voting decision durable before acknowledging it.
	if n.votedFor == "" {
		n.votedFor = a.CandidateID
		if err := n.persist(n.commitIndex); err != nil {
			return r, err
		}
	}

	// Give the candidate time to establish leadership.
	n.resetDeadline()
	r.VoteGranted = true
	return r, nil
}
