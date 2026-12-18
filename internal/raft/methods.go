package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"time"
)

// Run starts the node's background election loop.
func (n *Node) Run() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running || !n.Ready() {
		return
	}
	n.running = true
	n.lastContact = time.Now()
	n.wg.Go(n.electionLoop)
}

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

// ReplicateEntry hands the command to the leader via AppendEntries. After
// handoff only the caller's wait can be canceled; replication continues until
// leadership ends.
func (n *Node) ReplicateEntry(ctx context.Context, e WALEntry) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n.mu.Lock()
	if !n.running || n.draining || !n.Ready() {
		n.mu.Unlock()
		return 0, ErrNoQuorum
	}
	if n.state != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	term := n.currTerm
	n.mu.Unlock()

	e.Idx, e.Term = 1, term
	if e.Op == OpNoop || !validEntry(e, 1, 0, term) {
		return 0, errors.New("raft: invalid client command")
	}
	e.Idx = 0

	wait, cancel := context.WithTimeout(ctx, max(time.Second, 10*n.Config.RequestTimeout))
	defer cancel()

	entries := []WALEntry{e}
	reply, err := n.AppendEntries(wait, AppendArgs{
		ClusterID: n.membership.ClusterID,
		Term:      term,
		LeaderID:  n.membership.ID,
		Entries:   entries,
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return 0, ErrNoQuorum
		}
		return 0, err
	}
	if !reply.Success {
		return 0, ErrNotLeader
	}
	if err := n.waitApplied(wait, entries[0].Idx, term); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return 0, ErrNoQuorum
		}
		return 0, err
	}
	return entries[0].Idx, nil
}

func (n *Node) appendLeaderLocked(entries []WALEntry) bool {
	base := uint64(len(n.logEntries))
	for i := range entries {
		entries[i].Idx = base + uint64(i) + 1
	}
	if n.appendLocked(entries) != nil {
		return false
	}
	for _, p := range n.progress {
		signal(p.wake)
	}
	n.advanceCommitLocked()
	return true
}

func (n *Node) advanceCommitLocked() {
	matches := []uint64{uint64(len(n.logEntries))}
	for _, p := range n.progress {
		matches = append(matches, p.match)
	}
	slices.Sort(matches)
	index := matches[len(matches)-n.membership.quorum()]
	if index > n.commitIndex && n.termAt(index) == n.currTerm {
		_ = n.commitLocked(index)
	}
}

// IsLeader reports whether this node currently believes it is the leader.
func (n *Node) IsLeader() bool { return n.Status().Role == Leader }

// LeaderID returns the ID of the current leader, or empty string if unknown.
func (n *Node) LeaderID() string { return n.Status().LeaderID }

// Term returns the node's current Raft term.
func (n *Node) Term() uint64 { return n.Status().Term }

// Status returns a point-in-time snapshot of the node's consensus state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	recent := 1
	for _, p := range n.progress {
		if time.Since(p.contact) < n.Config.ElectionMaxTime {
			recent++
		}
	}
	writable := n.Ready() && !n.draining && n.state == Leader && n.termAt(n.applied) == n.currTerm && recent >= n.membership.quorum()
	return Status{ID: n.membership.ID, Peers: slices.Clone(n.membership.Peers), ClusterID: n.membership.ClusterID,
		Role: n.state, LeaderID: n.leaderID, Term: n.currTerm, LastIndex: uint64(len(n.logEntries)), CommitIndex: n.commitIndex,
		AppliedIndex: n.applied, AppliedTerm: n.termAt(n.applied), Writable: writable}
}
