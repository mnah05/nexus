package raft

import (
	"context"
	"errors"
	"slices"
	"time"
)

// ReplicateEntry [LEADER] is the client write entry point. It validates the
// command, hands it to the leader's proposal loop, and blocks until
// a quorum commits the entry and applyLoop writes it to PersistentStore.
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

	// After handoff a disconnect only interrupts the caller's wait.
	p := proposal{entry: e, assigned: make(chan uint64, 1)}
	timeout := func() error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return ErrNoQuorum
	}
	select {
	case n.proposals <- p:
	case <-wait.Done():
		return 0, timeout()
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	}
	select {
	case index := <-p.assigned:
		if index == 0 {
			return 0, ErrNotLeader
		}
		if err := n.waitApplied(wait, index, term); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return 0, timeout()
			}
			return 0, err
		}
		return index, nil
	case <-wait.Done():
		return 0, timeout()
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	}
}

type proposal struct {
	entry    WALEntry
	assigned chan uint64
}

// proposalLoop serializes leader disk work independently of peer workers.
// A wake is just a hint. Recompute quorum from the current term under lock.
func (n *Node) proposalLoop() {
	for {
		var p proposal
		select {
		case <-n.ctx.Done():
			return
		case p = <-n.proposals:
		case <-n.commitWake:
		}
		n.serial.Lock()
		n.mu.Lock()
		var index uint64
		if n.Ready() && n.state == Leader {
			if p.assigned == nil {
				n.advanceCommitLocked()
			} else if !n.draining && n.currTerm == p.entry.Term {
				entries := []WALEntry{p.entry}
				if n.appendLeaderLocked(entries) {
					index = entries[0].Idx
				}
			}
		}
		n.mu.Unlock()
		n.serial.Unlock()
		if p.assigned != nil {
			p.assigned <- index
		}
	}
}

// appendLeaderLocked [LEADER] assigns sequential log indices to new entries on
// the leader, persists them to .log, wakes all peer replicators, and checks if
// commitIndex can already advance (e.g. in a 1-node cluster).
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

// advanceCommitLocked [LEADER] finds the highest log index replicated on a
// majority of nodes (leader + peers) and commits it if it belongs to the
// current term.
func (n *Node) advanceCommitLocked() {
	matches := []uint64{uint64(len(n.logEntries))}
	for _, p := range n.progress {
		matches = append(matches, p.match)
	}
	slices.Sort(matches)
	// Sorting ascending puts the quorum-highest match at len-quorum.
	index := matches[len(matches)-n.membership.quorum()]
	// Only commit entries from the current term by counting replicas.
	if index > n.commitIndex && n.termAt(index) == n.currTerm {
		_ = n.commitLocked(index)
	}
}

// replicator runs on the LEADER (one goroutine per peer for the current term).
// It sends AppendEntries RPCs (heartbeats or up to 32 log entries at a time)
// and updates that peer's match/next progress from the reply.
// A peer has at most one RPC in flight in this term. A slow minority cannot
// block requests to other peers. Retries include uncommitted proposals.
func (n *Node) replicator(peer string, term uint64, p *progress) {
	ticker := time.NewTicker(n.Config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
		case <-p.wake:
		}
		n.mu.Lock()
		if !n.Ready() || n.state != Leader || n.currTerm != term {
			n.mu.Unlock()
			return
		}
		prev := p.next - 1
		limit := min(prev+32, uint64(len(n.logEntries)))
		end := prev + uint64(batchSize(n.logEntries[prev:limit]))
		entries := append([]WALEntry(nil), n.logEntries[prev:end]...)
		a := AppendArgs{ClusterID: n.membership.ClusterID, LeaderID: n.membership.ID, Term: term, LeaderCommit: n.commitIndex, PrevLogIndex: prev, PrevLogTerm: n.termAt(prev), Entries: entries}
		n.mu.Unlock()
		ctx, cancel := context.WithTimeout(n.ctx, n.Config.RequestTimeout)
		r, err := n.transport.AppendEntries(ctx, peer, a)
		cancel()
		if err != nil || r.VoterID != peer || r.ClusterID != a.ClusterID {
			continue
		}
		// Handle the peer's reply back on the leader:
		// 1. Higher term -> this leader is stale, step down immediately.
		if r.Term > term {
			n.serial.Lock()
			n.mu.Lock()
			_ = n.observeTermLocked(r.Term)
			n.mu.Unlock()
			n.serial.Unlock()
			return
		}
		n.mu.Lock()
		if !n.Ready() || n.state != Leader || n.currTerm != term {
			n.mu.Unlock()
			return
		}
		if r.Term == term {
			if r.Success {
				p.contact = time.Now()

				if len(entries) > 0 {
					// Peer persisted up through end; advance its watermarks.
					p.match = end
					p.next = end + 1
					if end > n.commitIndex {
						signal(n.commitWake)
					}
				}
				// Pipeline immediately if more entries remain or the peer needs our newer commitIndex.
				if end < uint64(len(n.logEntries)) || a.LeaderCommit < n.commitIndex {
					signal(p.wake)
				}
			} else if r.ConflictIndex > 0 && r.ConflictIndex <= prev && r.ConflictIndex > p.match {
				// Peer's log diverged or is missing entries; jump p.next back and retry.
				p.next = r.ConflictIndex
				signal(p.wake)
			}
		}
		n.mu.Unlock()
	}
}

var errMembership = errors.New("raft: wrong cluster or sender")

// AppendEntries handles only peer RPCs. Local proposals never come from
// the wire, even when the sender names this node.
func (n *Node) AppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
	if !n.membership.accepts(a.LeaderID, a.ClusterID) {
		return AppendReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()

	// Step down to Follower if the sender has a higher term.
	if err := n.observeTermLocked(a.Term); err != nil {
		return AppendReply{}, err
	}
	r := AppendReply{Term: n.currTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	// Reject stale leaders (a.Term < n.currTerm); a current Leader exits here.
	if a.Term == 0 || a.Term < n.currTerm {
		return r, nil
	}
	// Step down if we were still a Candidate in this same term.
	if n.state != Follower {
		n.notifyLocked()
	}
	// From here on, this node acts as a Follower for Leader a.LeaderID.
	n.state, n.leaderID, n.lastContact = Follower, a.LeaderID, time.Now()
	// Log continuity check: follower must have PrevLogIndex with matching PrevLogTerm.
	// If not, return ConflictIndex so the leader can skip straight back to the divergence point.
	last := uint64(len(n.logEntries))
	if a.PrevLogIndex > last {
		r.ConflictIndex = last + 1
		return r, nil
	}
	if conflict := n.termAt(a.PrevLogIndex); conflict != a.PrevLogTerm {
		r.ConflictIndex = a.PrevLogIndex
		for r.ConflictIndex > 1 && n.termAt(r.ConflictIndex-1) == conflict {
			r.ConflictIndex--
		}
		return r, nil
	}
	// Validate incoming entries and skip any prefix that already matches our log.
	prev := a.PrevLogTerm
	first := len(a.Entries)
	for i, e := range a.Entries {
		idx := a.PrevLogIndex + uint64(i) + 1
		if !validEntry(e, idx, prev, a.Term) {
			return r, nil
		}
		prev = e.Term
		if first < len(a.Entries) {
			continue
		}
		if idx > last || n.termAt(idx) != e.Term {
			if idx <= n.commitIndex {
				return r, nil
			}
			first = i
		} else if n.logEntries[idx-1] != e {
			return r, nil
		}
	}
	// Truncate any conflicting suffix (if replacing) and append + fsync new entries.
	if first < len(a.Entries) {
		if err := n.appendLocked(a.Entries[first:]); err != nil {
			return r, err
		}
	}
	// Advance follower's commitIndex up to LeaderCommit, capped at the prefix we actually have.
	// A delayed heartbeat only confirms the prefix it names.
	end := a.PrevLogIndex + uint64(len(a.Entries))
	if err := n.commitLocked(min(a.LeaderCommit, end)); err != nil {
		return r, err
	}
	r.Success = true
	return r, nil
}
