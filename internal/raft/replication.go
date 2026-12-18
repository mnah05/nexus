package raft

import (
	"context"
	"errors"
	"slices"
	"time"
)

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
	e.Term, e.Idx = n.currentTerm, 0
	if e.Op == OpNoop || !e.validCommand() {
		n.mu.Unlock()
		return 0, errors.New("raft: invalid client command")
	}
	wait, cancel := context.WithTimeout(ctx, max(time.Second, 10*n.Config.RequestTimeout))
	defer cancel()
	done := make(chan uint64, 1)
	// Once persistence begins, cancellation can abandon only the waiter.
	n.wg.Go(func() {
		n.serial.Lock()
		defer n.serial.Unlock()
		n.mu.Lock()
		defer n.mu.Unlock()
		if wait.Err() != nil || !n.Ready() {
			return
		}
		if n.role != Leader || n.currentTerm != e.Term || n.draining {
			done <- 0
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
	})
	n.mu.Unlock()
	select {
	case idx := <-done:
		if idx == 0 {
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
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return 0, ErrNoQuorum
	}
}

// advanceCommit syncs the highest current-term majority index off the heartbeat path.
func (n *Node) advanceCommit() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.commitWake:
		}
		n.serial.Lock()
		n.mu.Lock()
		if n.Ready() && n.role == Leader {
			matches := append([]uint64{n.lastIndex()}, n.matchIndex...)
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
	if len(n.membership.Peers) == 0 {
		if n.lastIndex() > n.commitIndex {
			signal(n.commitWake)
		}
		return
	}
	for i, peer := range n.membership.Peers {
		if n.sending[i] {
			continue
		}
		n.sending[i] = true
		prev := n.nextIndex[i] - 1
		batch := n.log[prev+1 : min(prev+32, n.lastIndex())+1]
		entries := slices.Clone(batch[:batchSize(batch)])
		a := AppendArgs{
			Term: n.currentTerm, ClusterID: n.membership.ClusterID, LeaderID: n.membership.ID,
			PrevLogIndex: prev, PrevLogTerm: n.log[prev].Term, Entries: entries, LeaderCommit: n.commitIndex,
		}
		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.Config.RequestTimeout)
			defer cancel()
			r, err := n.transport.AppendEntries(ctx, peer, a)
			valid := err == nil && r.VoterID == peer && r.ClusterID == a.ClusterID
			// Higher terms always supersede us, even from a prior round.
			if valid && r.Term > a.Term {
				n.serial.Lock()
				defer n.serial.Unlock()
				n.mu.Lock()
				defer n.mu.Unlock()
				_ = n.observeTerm(r.Term)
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
					n.replicate()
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
				n.replicate()
			}
		})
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
		n.role = Follower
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
