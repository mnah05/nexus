package raft

import (
	"context"
	"errors"
	"slices"
	"time"
)

// ReplicateEntry [LEADER] is the client write entry point. It validates the
// command, appends it to the leader's log via AppendEntries, and blocks until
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

	// Step 1: Append the entry to the leader's own log and wake peer replicators.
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
	// Step 2: Block until a quorum replicates the entry, commitIndex advances,
	// and applyLoop writes it to KV.
	if err := n.waitApplied(wait, entries[0].Idx, term); err != nil {
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			return 0, ErrNoQuorum
		}
		return 0, err
	}
	return entries[0].Idx, nil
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
		end := min(prev+32, uint64(len(n.logEntries)))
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
				shouldAdvance := false
				if len(entries) > 0 {
					// Peer persisted up through end; advance its watermarks.
					p.match = end
					p.next = end + 1
					shouldAdvance = end > n.commitIndex
				}
				// Pipeline immediately if more entries remain or the peer needs our newer commitIndex.
				if end < uint64(len(n.logEntries)) || a.LeaderCommit < n.commitIndex {
					signal(p.wake)
				}
				// Re-check quorum commit under serial -> mu so commitIndex advances if a majority now has end.
				if shouldAdvance {
					n.mu.Unlock()
					n.serial.Lock()
					n.mu.Lock()
					if n.Ready() && n.state == Leader && n.currTerm == term {
						n.advanceCommitLocked()
					}
					n.mu.Unlock()
					n.serial.Unlock()
					continue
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

// AppendEntries has two distinct callers/paths:
//  1. LEADER (local == true): Called internally by the leader itself (with
//     LeaderID == self and Entries[0].Idx == 0) to assign log indices and
//     persist new client/noop entries locally via appendLeaderLocked.
//  2. FOLLOWER (local == false): Called by a peer's transport receiving an RPC
//     from a remote leader (heartbeats or log replication).
//     - A Candidate or stale Leader with a lower term steps down via observeTermLocked.
//     - A same-term Candidate steps down to Follower when n.state != Follower.
//     - A current Leader receiving a stale leader's RPC (a.Term < n.currTerm)
//       rejects it and returns its higher Term so the old leader steps down.
func (n *Node) AppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
	// local is true only when this node itself is proposing new entries (Idx == 0
	// signals that indices have not been assigned yet).
	local := a.LeaderID == n.membership.ID && a.ClusterID == n.membership.ClusterID && len(a.Entries) > 0 && a.Entries[0].Idx == 0
	if !local && !n.membership.accepts(a.LeaderID, a.ClusterID) {
		return AppendReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}
	n.mu.Lock()
	defer n.mu.Unlock()

	// LEADER PATH: append new entries to the leader's own log and trigger replication.
	if local {
		r := AppendReply{Term: n.currTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
		if n.Ready() && !n.draining && n.state == Leader && a.Term == n.currTerm {
			r.Success = n.appendLeaderLocked(a.Entries)
		}
		return r, nil
	}

	// FOLLOWER PATH: handle an AppendEntries RPC from a remote leader.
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
