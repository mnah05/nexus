package raft

import (
	"context"
	"errors"
	"slices"
	"time"
)

// OpType identifies a replicated key/value mutation.
type OpType string

const (
	OpSet  OpType = "SET"
	OpDel  OpType = "DEL"
	OpNoop OpType = "NOOP"
)

// Entry is the replicated command stored in the Raft log.
type Entry struct {
	Idx  uint64
	Op   OpType
	Term uint64
	Key  string
	Val  string
}

// AppendArgs is sent by the leader for heartbeats and log replication. An empty
// Entries slice is a heartbeat. PrevLogIndex/PrevLogTerm let the follower verify
// that its log matches the leader's right before the new entries.
type AppendArgs struct {
	ClusterID    string  `json:"cluster_id"`
	Term         uint64  `json:"term"`
	LeaderID     string  `json:"leader_id"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit"`
}

// AppendReply is a follower's response to AppendArgs.
type AppendReply struct {
	ClusterID     string `json:"cluster_id"`
	VoterID       string `json:"voter_id"`
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
}

// lastIndex excludes the sentinel stored at index zero. Call with mu held.
func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }

// lastTerm returns zero for an empty log. Call with mu held.
func (n *Node) lastTerm() uint64 { return n.log[n.lastIndex()].Term }

// validEntry checks index continuity, term ordering, and payloads on receipt and recovery.
func validEntry(e Entry, index, prevTerm, term uint64) bool {
	if e.Idx != index || index == 0 || e.Term == 0 || e.Term < prevTerm || e.Term > term {
		return false
	}
	return e.validCommand()
}

func (e Entry) validCommand() bool {
	switch e.Op {
	case OpSet:
		return e.Key != ""
	case OpDel:
		return e.Key != "" && e.Val == ""
	case OpNoop:
		return e.Key == "" && e.Val == ""
	}
	return false
}

// Submit queues a client command on the leader and waits for local application.
func (n *Node) Submit(ctx context.Context, e Entry) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	n.mu.Lock()
	if !n.Ready() || n.draining {
		n.mu.Unlock()
		return 0, ErrNoQuorum
	}
	if n.role != Leader || !n.running {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}
	if e.Op == OpNoop || !e.validCommand() {
		n.mu.Unlock()
		return 0, errors.New("raft: invalid client command")
	}
	e.Term = n.currentTerm
	n.mu.Unlock()
	wait, cancel := context.WithTimeoutCause(ctx, max(time.Second, 10*n.RequestTimeout), ErrNoQuorum)
	defer cancel()
	done := make(chan uint64, 1)
	// The commit worker runs this with serial and mu held.
	submit := func() {
		if wait.Err() != nil || !n.Ready() {
			return
		}
		if n.role != Leader || n.currentTerm != e.Term || n.draining {
			close(done)
			return
		}
		e.Idx = n.lastIndex() + 1
		if n.persist(n.commitIndex, e) != nil {
			return
		}
		if wait.Err() == nil {
			n.waiters[e.Idx] = done
		}
		n.replicate()
	}
	// An unbuffered handoff lets canceled callers leave without queuing work.
	select {
	case n.submissions <- submit:
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	case <-wait.Done():
		return 0, context.Cause(wait)
	}
	// Once persistence begins, cancellation abandons only the waiter.
	select {
	case idx, applied := <-done:
		if !applied {
			return 0, ErrNotLeader
		}
		return idx, nil
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	case <-wait.Done():
		n.mu.Lock()
		if n.waiters[e.Idx] == done {
			delete(n.waiters, e.Idx)
		}
		n.mu.Unlock()
		return 0, context.Cause(wait)
	}
}

// advanceCommit serializes leader writes and syncs the highest current-term majority index.
func (n *Node) advanceCommit() {
	matches := make([]uint64, len(n.membership.Voters))
	for {
		var submit func()
		select {
		case <-n.ctx.Done():
			return
		case submit = <-n.submissions:
		case <-n.commitWake:
		}
		n.serial.Lock()
		n.mu.Lock()
		if submit != nil {
			submit()
		} else if n.Ready() && n.role == Leader {
			matches[0] = n.lastIndex()
			copy(matches[1:], n.matchIndex)
			slices.Sort(matches)
			idx := matches[len(matches)-n.membership.quorum()]
			if idx > n.commitIndex && n.log[idx].Term == n.currentTerm && n.persist(idx) == nil {
				n.replicate()
			}
		}
		n.mu.Unlock()
		n.serial.Unlock()
	}
}

// replicate starts one bounded append or heartbeat per idle peer while mu protects the snapshot.
func (n *Node) replicate() {
	if len(n.membership.Peers) == 0 && n.lastIndex() > n.commitIndex {
		signal(n.commitWake)
		return
	}
	// A retry or another batch belongs to the same peer, independent of other RPCs.
	var send func(int)
	send = func(i int) {
		peer := n.membership.Peers[i]
		n.sending[i] = true
		prev := n.nextIndex[i] - 1
		suffix := n.log[prev+1:]
		entries := slices.Clone(suffix[:batchSize(suffix)])
		a := AppendArgs{
			Term: n.currentTerm, ClusterID: n.membership.ClusterID, LeaderID: n.membership.ID,
			PrevLogIndex: prev, PrevLogTerm: n.log[prev].Term, Entries: entries, LeaderCommit: n.commitIndex,
		}
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.RequestTimeout)
			defer cancel()
			r, err := n.transport.AppendEntries(ctx, peer, a)
			valid := err == nil && r.VoterID == peer && r.ClusterID == a.ClusterID
			// Higher terms always supersede us, even from a prior round.
			if valid && r.Term > a.Term {
				n.serial.Lock()
				defer n.serial.Unlock()
				n.mu.Lock()
				defer n.mu.Unlock()
				_ = n.observeTerm(r.Term, "")
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if !n.Ready() || n.role != Leader || n.currentTerm != a.Term {
				return
			}
			n.sending[i] = false
			if !valid || r.Term != a.Term {
				return
			}
			if !r.Success {
				// Use the follower's conflict hint, or back up by one.
				next := r.ConflictIndex
				if next == 0 || next > prev {
					next = prev
				}
				if next > n.matchIndex[i] {
					n.nextIndex[i] = next
					send(i)
				}
				return
			}
			n.contact[i] = time.Now()
			end := prev + uint64(len(entries))
			if len(entries) > 0 {
				n.matchIndex[i], n.nextIndex[i] = end, end+1
				if end > n.commitIndex {
					signal(n.commitWake)
				}
			}
			if end < n.lastIndex() || a.LeaderCommit < n.commitIndex {
				send(i)
			}
		})
	}
	for i := range n.sending {
		if !n.sending[i] {
			send(i)
		}
	}
}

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
	if err := n.observeTerm(a.Term, a.LeaderID); err != nil {
		return AppendReply{}, err
	}
	r := AppendReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}
	if a.Term == 0 || a.Term != n.currentTerm {
		return r, nil
	}
	n.resetDeadline()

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
