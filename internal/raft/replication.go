package raft

import (
	"context"
	"errors"
	"time"
)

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
					p.match = end
					p.next = end + 1
					shouldAdvance = end > n.commitIndex
				}
				if end < uint64(len(n.logEntries)) || a.LeaderCommit < n.commitIndex {
					signal(p.wake)
				}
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
				p.next = r.ConflictIndex
				signal(p.wake)
			}
		}
		n.mu.Unlock()
	}
}

var errMembership = errors.New("raft: wrong cluster or sender")

// RequestVote handles an incoming RequestVote RPC from a candidate.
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
	if a.Term == 0 || a.Term < n.currTerm || (n.votedFor != "" && n.votedFor != a.CandidateID) {
		return r, nil
	}
	last := uint64(len(n.logEntries))
	if a.LastLogTerm < n.termAt(last) || (a.LastLogTerm == n.termAt(last) && a.LastLogIndex < last) {
		return r, nil
	}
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

// AppendEntries appends entries locally on the leader or handles an incoming
// AppendEntries heartbeat/replication RPC on a follower.
func (n *Node) AppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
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

	if local {
		r := AppendReply{Term: n.currTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
		if n.Ready() && !n.draining && n.state == Leader && a.Term == n.currTerm {
			r.Success = n.appendLeaderLocked(a.Entries)
		}
		return r, nil
	}

	if err := n.observeTermLocked(a.Term); err != nil {
		return AppendReply{}, err
	}
	r := AppendReply{Term: n.currTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	if a.Term == 0 || a.Term < n.currTerm {
		return r, nil
	}
	if n.state != Follower {
		n.notifyLocked()
	}
	n.state, n.leaderID, n.lastContact = Follower, a.LeaderID, time.Now()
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
	if first < len(a.Entries) {
		if err := n.appendLocked(a.Entries[first:]); err != nil {
			return r, err
		}
	}
	// A delayed heartbeat only confirms the prefix it names.
	end := a.PrevLogIndex + uint64(len(a.Entries))
	if err := n.commitLocked(min(a.LeaderCommit, end)); err != nil {
		return r, err
	}
	r.Success = true
	return r, nil
}
