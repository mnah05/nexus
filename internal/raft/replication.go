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
				if len(entries) > 0 {
					p.match = end
					p.next = end + 1
					if end > n.commitIndex {
						signal(n.commitWake)
					}
				}
				if end < uint64(len(n.logEntries)) || a.LeaderCommit < n.commitIndex {
					signal(p.wake)
				}
			} else if r.ConflictIndex > 0 && r.ConflictIndex <= prev && r.ConflictIndex > p.match {
				p.next = r.ConflictIndex
				signal(p.wake)
			}
		}
		n.mu.Unlock()
	}
}

// Keep metadata fsync off the peer workers. Recompute the majority from
// the active term's progress after acquiring the serialization lock.
func (n *Node) commitLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.commitWake:
		}
		n.serial.Lock()
		n.mu.Lock()
		if n.Ready() && n.state == Leader {
			n.advanceLocked()
		}
		n.mu.Unlock()
		n.serial.Unlock()
	}
}

var errMembership = errors.New("raft: wrong cluster or sender")

// HandleRequestVote processes an incoming RequestVote RPC from a candidate.
func (n *Node) HandleRequestVote(ctx context.Context, a RequestArgs) (RequestReply, error) {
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

// HandleAppendEntries processes an incoming AppendEntries heartbeat or log
// replication RPC from the leader.
func (n *Node) HandleAppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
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
		r.ConflictIndex = n.firstIndexOfTermLocked(a.PrevLogIndex, conflict)
		return r, nil
	}
	first, ok := n.findAppendStartLocked(a)
	if !ok {
		return r, nil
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

func (n *Node) firstIndexOfTermLocked(index, term uint64) uint64 {
	for index > 1 && n.termAt(index-1) == term {
		index--
	}
	return index
}

func (n *Node) findAppendStartLocked(a AppendArgs) (int, bool) {
	last := uint64(len(n.logEntries))
	prev := a.PrevLogTerm
	first := len(a.Entries)
	for i, e := range a.Entries {
		idx := a.PrevLogIndex + uint64(i) + 1
		if !validEntry(e, idx, prev, a.Term) {
			return 0, false
		}
		prev = e.Term
		if first < len(a.Entries) {
			continue
		}
		if idx > last || n.termAt(idx) != e.Term {
			if idx <= n.commitIndex {
				return 0, false
			}
			first = i
		} else if n.logEntries[idx-1] != e {
			return 0, false
		}
	}
	return first, true
}
