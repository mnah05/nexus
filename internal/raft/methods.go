package raft

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"time"
)

// Run starts the node's background election, proposal, and commit loops.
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
	n.wg.Go(n.commitLoop)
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
		n.campaign(timeout)
	}
}

func (n *Node) campaign(timeout time.Duration) {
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
	votes := map[string]bool{n.membership.ID: true}
	if len(votes) >= n.membership.quorum() {
		n.winLocked()
		return
	}
	last := uint64(len(n.logEntries))
	a := RequestArgs{ClusterID: n.membership.ClusterID, Term: n.currTerm, CandidateID: n.membership.ID, LastLogIndex: last, LastLogTerm: n.termAt(last)}
	for _, peer := range n.membership.Peers {
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.Config.RequestTimeout)
			defer cancel()
			r, err := n.transport.RequestVote(ctx, peer, a)
			if err != nil || r.VoterID != peer || r.ClusterID != a.ClusterID {
				return
			}
			n.serial.Lock()
			defer n.serial.Unlock()
			n.mu.Lock()
			defer n.mu.Unlock()
			if n.observeTermLocked(r.Term) != nil || !r.VoteGranted || r.Term != a.Term || n.currTerm != a.Term || n.state != Candidate {
				return
			}
			votes[peer] = true
			if len(votes) >= n.membership.quorum() {
				n.winLocked()
			}
		})
	}
}

// serial keeps client proposals behind the leader's first current-term entry.
func (n *Node) winLocked() {
	n.state, n.leaderID = Leader, n.membership.ID
	n.progress = make(map[string]*progress)
	term := n.currTerm
	for _, peer := range n.membership.Peers {
		p := &progress{wake: make(chan struct{}, 1), next: uint64(len(n.logEntries)) + 1}
		n.progress[peer] = p
		n.wg.Go(func() { n.replicator(peer, term, p) })
	}
	n.replicateLocked()
	n.proposeLocked(WALEntry{Op: OpNoop, Term: term})
}

func (n *Node) replicateLocked() {
	for _, p := range n.progress {
		signal(p.wake)
	}
}

// ReplicateEntry hands the command to the node. After handoff only the
// caller's wait can be canceled. Replication continues until leadership ends.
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
	e.Idx, e.Term = 1, n.currTerm
	n.mu.Unlock()
	if e.Op == OpNoop || !validEntry(e, 1, 0, e.Term) {
		return 0, errors.New("raft: invalid client command")
	}
	wait, cancel := context.WithTimeout(ctx, max(time.Second, 10*n.Config.RequestTimeout))
	defer cancel()
	p := proposal{entry: e, assigned: make(chan uint64, 1)}
	select {
	case n.proposals <- p:
	case <-wait.Done():
		return 0, waitError(ctx)
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	}
	select {
	case idx := <-p.assigned:
		if idx == 0 {
			return 0, ErrNotLeader
		}
		if err := n.waitApplied(wait, idx, e.Term); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return 0, waitError(ctx)
			}
			return 0, err
		}
		return idx, nil
	case <-wait.Done():
		return 0, waitError(ctx)
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	}
}

func waitError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return ErrNoQuorum
}

func (n *Node) proposalLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case p := <-n.proposals:
			n.serial.Lock()
			n.mu.Lock()
			var index uint64
			if n.Ready() && !n.draining && n.state == Leader && p.entry.Term == n.currTerm {
				index = n.proposeLocked(p.entry)
			}
			n.mu.Unlock()
			n.serial.Unlock()
			p.assigned <- index
		}
	}
}

func (n *Node) proposeLocked(e WALEntry) uint64 {
	e.Idx = uint64(len(n.logEntries)) + 1
	if n.appendLocked([]WALEntry{e}) != nil {
		return 0
	}
	n.replicateLocked()
	n.advanceLocked()
	return e.Idx
}

func (n *Node) advanceLocked() {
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
