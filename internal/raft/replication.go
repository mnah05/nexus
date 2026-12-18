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
func (n *Node) ReplicateEntry(ctx context.Context, e Entry) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n.mu.Lock()
	if !n.running || n.draining || !n.Ready() {
		n.mu.Unlock()
		return 0, ErrNoQuorum
	}
	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	term := n.currentTerm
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
	entry    Entry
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
		if n.Ready() && n.role == Leader {
			if p.assigned == nil {
				n.advanceCommitLocked()
			} else if !n.draining && n.currentTerm == p.entry.Term {
				entries := []Entry{p.entry}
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
func (n *Node) appendLeaderLocked(entries []Entry) bool {
	base := n.lastIndex()
	for i := range entries {
		entries[i].Idx = base + uint64(i) + 1
	}
	if n.persist(n.commitIndex, entries...) != nil {
		return false
	}
	n.advanceCommitLocked()
	return true
}

// advanceCommitLocked [LEADER] finds the highest log index replicated on a
// majority of nodes (leader + peers) and commits it if it belongs to the
// current term.
func (n *Node) advanceCommitLocked() {
	matches := append([]uint64{n.lastIndex()}, n.matchIndex...)
	slices.Sort(matches)
	// Sorting ascending puts the quorum-highest match at len-quorum.
	index := matches[len(matches)-n.membership.quorum()]
	// Only commit entries from the current term by counting replicas.
	if index > n.commitIndex && n.log[index].Term == n.currentTerm {
		_ = n.persist(index)
	}
}

// replicator runs on the LEADER (one goroutine per peer for the current term).
// It sends AppendEntries RPCs (heartbeats or up to 32 log entries at a time)
// and updates that peer's match/next progress from the reply.
// A peer has at most one RPC in flight in this term. A slow minority cannot
// block requests to other peers. Retries include uncommitted proposals.
func (n *Node) replicator(i int, term uint64, wake chan struct{}) {
	peer := n.membership.Peers[i]
	ticker := time.NewTicker(n.Config.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
		case <-wake:
		}
		n.mu.Lock()
		if !n.Ready() || n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		prev := n.nextIndex[i] - 1
		limit := min(prev+32, n.lastIndex())
		end := prev + uint64(batchSize(n.log[prev+1:limit+1]))
		entries := append([]Entry(nil), n.log[prev+1:end+1]...)
		a := AppendArgs{ClusterID: n.membership.ClusterID, LeaderID: n.membership.ID, Term: term, LeaderCommit: n.commitIndex, PrevLogIndex: prev, PrevLogTerm: n.log[prev].Term, Entries: entries}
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
			_ = n.observeTerm(r.Term)
			n.mu.Unlock()
			n.serial.Unlock()
			return
		}
		n.mu.Lock()
		if !n.Ready() || n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}
		if r.Term == term {
			if r.Success {
				n.contact[i] = time.Now()

				if len(entries) > 0 {
					// Peer persisted up through end; advance its watermarks.
					n.matchIndex[i] = end
					n.nextIndex[i] = end + 1
					if end > n.commitIndex {
						signal(n.commitWake)
					}
				}
				// Pipeline immediately if more entries remain or the peer needs our newer commitIndex.
				if end < n.lastIndex() || a.LeaderCommit < n.commitIndex {
					signal(wake)
				}
			} else if r.ConflictIndex > 0 && r.ConflictIndex <= prev && r.ConflictIndex > n.matchIndex[i] {
				// Peer's log diverged or is missing entries; jump n.nextIndex[i] back and retry.
				n.nextIndex[i] = r.ConflictIndex
				signal(wake)
			}
		}
		n.mu.Unlock()
	}
}

var errMembership = errors.New("raft: wrong cluster or sender")

// AppendEntries verifies the leader's prefix and durably replaces only conflicting uncommitted entries.
func (n *Node) AppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
	if !n.membership.accepts(a.LeaderID, a.ClusterID) {
		return AppendReply{}, errMembership
	}
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}
	if err := n.observeTerm(a.Term); err != nil {
		return AppendReply{}, err
	}
	r := AppendReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	if a.Term == 0 || a.Term != n.currentTerm {
		return r, nil
	}
	if n.role != Follower {
		n.notifyLocked()
	}
	n.role, n.leaderID, n.lastContact = Follower, a.LeaderID, time.Now()

	prev := a.PrevLogIndex
	if prev > n.lastIndex() {
		r.ConflictIndex = n.lastIndex() + 1
		return r, nil
	}
	if conflict := n.log[prev].Term; conflict != a.PrevLogTerm {
		r.ConflictIndex = prev
		for r.ConflictIndex > 1 && n.log[r.ConflictIndex-1].Term == conflict {
			r.ConflictIndex--
		}
		return r, nil
	}

	// Check the complete batch before touching disk, including the replacement suffix.
	matched, term := 0, a.PrevLogTerm
	for i, e := range a.Entries {
		index := prev + uint64(i) + 1
		if !validEntry(e, index, term, a.Term) {
			return r, nil
		}
		term = e.Term
		if i != matched || index > n.lastIndex() {
			continue
		}
		if n.log[index] == e {
			matched++
			continue
		}
		if index <= n.commitIndex || n.log[index].Term == e.Term {
			return r, nil
		}
	}
	// Delayed heartbeats prove agreement only through their named prefix.
	end := prev + uint64(len(a.Entries))
	commit := max(n.commitIndex, min(a.LeaderCommit, end))
	if matched < len(a.Entries) || commit > n.commitIndex {
		if err := n.persist(commit, a.Entries[matched:]...); err != nil {
			return r, err
		}
	}
	r.Success = true
	return r, nil
}
