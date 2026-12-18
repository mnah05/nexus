package raft

import (
	"context"
	"errors"
	"slices"
	"time"
)

// OpType identifies a command replicated through the Raft log.
type OpType string

const (
	OpSet  OpType = "SET"
	OpDel  OpType = "DEL"
	OpNoop OpType = "NOOP" // Establishes current-term commitment without modifying KV state.
)

// Entry represents a replicated command.
// Idx determines execution order, while Term identifies the leadership
// period in which the entry was created.
type Entry struct {
	Idx  uint64
	Op   OpType
	Term uint64
	Key  string
	Val  string
}

// AppendArgs is the AppendEntries RPC payload used for replication
// and heartbeats. An empty Entries slice represents a heartbeat.
//
// PrevLogIndex and PrevLogTerm establish a matching log prefix.
// LeaderCommit communicates the leader's committed progress.
type AppendArgs struct {
	ClusterID    string  `json:"cluster_id"`
	Term         uint64  `json:"term"`
	LeaderID     string  `json:"leader_id"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit"`
}

// AppendReply reports whether a follower accepted the replication request.
// ConflictIndex helps the leader locate a matching prefix without
// retrying every preceding entry individually.
type AppendReply struct {
	ClusterID     string `json:"cluster_id"`
	VoterID       string `json:"voter_id"`
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
}

// lastIndex excludes the sentinel at index zero, allowing Raft indexes
// to correspond directly to slice positions. Caller must hold mu.
func (n *Node) lastIndex() uint64 { return uint64(len(n.log) - 1) }

// lastTerm returns the latest log entry's term, or zero for an empty log.
// Caller must hold mu.
func (n *Node) lastTerm() uint64 { return n.log[n.lastIndex()].Term }

// validEntry enforces log invariants during replication and disk recovery:
// contiguous indexes, non-decreasing terms and valid command payloads.
func validEntry(e Entry, index, prevTerm, term uint64) bool {
	if e.Idx != index || index == 0 || e.Term == 0 || e.Term < prevTerm || e.Term > term {
		return false
	}
	return e.validCommand()
}

// validCommand validates operation-specific payload requirements.
// NOOP is reserved for internal Raft operations.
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

// Submit accepts a client command on the active leader and waits until
// the entry is committed and applied to the local KV state machine.
//
// Write path: Submit -> advanceCommit -> persist -> replicate -> apply.
func (n *Node) Submit(ctx context.Context, e Entry) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	// Reject writes when the node is unavailable, draining or not leader.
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

	// Bind the command to the current leadership term.
	// The commit worker revalidates this before persistence.
	e.Term = n.currentTerm
	n.mu.Unlock()

	// Bound the client's wait for commitment and local application.
	wait, cancel := context.WithTimeoutCause(ctx, max(time.Second, 10*n.RequestTimeout), ErrNoQuorum)
	defer cancel()
	done := make(chan uint64, 1)

	// Executed by advanceCommit with serial and mu held.
	// Serializing submissions prevents conflicting index assignments
	// and concurrent persistent log mutations.
	submit := func() {
		if wait.Err() != nil || !n.Ready() {
			return
		}

		// Leadership may have changed while waiting for the worker.
		if n.role != Leader || n.currentTerm != e.Term || n.draining {
			close(done)
			return
		}

		// Assign the next index and durably append before replication.
		e.Idx = n.lastIndex() + 1
		if n.persist(n.commitIndex, e) != nil {
			return
		}

		// apply() notifies this waiter after executing the committed entry.
		if wait.Err() == nil {
			n.waiters[e.Idx] = done
		}
		n.replicate()
	}

	// Unbuffered handoff provides backpressure and allows canceled
	// callers to leave without accumulating queued submissions.
	select {
	case n.submissions <- submit:
	case <-n.ctx.Done():
		return 0, n.ctx.Err()
	case <-wait.Done():
		return 0, context.Cause(wait)
	}

	// Cancellation after persistence begins abandons the client's wait,
	// not the log entry. The operation may still be committed later.
	select {
	case idx, applied := <-done:
		// observeTerm closes pending waiters on leadership loss.
		if !applied {
			return 0, ErrNotLeader
		}
		return idx, nil

	case <-n.ctx.Done():
		return 0, n.ctx.Err()

	case <-wait.Done():
		// Remove only this request's waiter to avoid deleting
		// another waiter associated with a reused log index.
		n.mu.Lock()
		if n.waiters[e.Idx] == done {
			delete(n.waiters, e.Idx)
		}
		n.mu.Unlock()
		return 0, context.Cause(wait)
	}
}

// advanceCommit is the background worker responsible for serializing
// client submissions and advancing the leader's commit index.
//
// An entry becomes eligible for direct commitment when a majority
// has replicated it and it belongs to the current term.
func (n *Node) advanceCommit() {
	matches := make([]uint64, len(n.membership.Voters))

	for {
		var submit func()

		// Wake on a new client command, replication progress or shutdown.
		select {
		case <-n.ctx.Done():
			return
		case submit = <-n.submissions:
		case <-n.commitWake:
		}

		// Keep lock ordering consistent with elections and persistence.
		n.serial.Lock()
		n.mu.Lock()

		if submit != nil {
			submit()
		} else if n.Ready() && n.role == Leader {

			// Include the leader's durable log alongside the highest
			// confirmed replicated index of every follower.
			matches[0] = n.lastIndex()
			copy(matches[1:], n.matchIndex)

			// The quorum position in the sorted indexes identifies
			// the highest index replicated on a majority of voters.
			slices.Sort(matches)
			idx := matches[len(matches)-n.membership.quorum()]

			// Never directly commit previous-term entries by counting
			// replicas. Committing a current-term entry commits its prefix.
			//
			// persist() durably advances commitIndex and wakes apply().
			if idx > n.commitIndex && n.log[idx].Term == n.currentTerm && n.persist(idx) == nil {
				// Propagate the updated commit index to followers.
				n.replicate()
			}
		}

		n.mu.Unlock()
		n.serial.Unlock()
	}
}

// replicate initiates bounded AppendEntries RPCs to idle followers.
// Caller must hold mu.
//
// Each peer progresses independently, with at most one active
// replication request per peer in the current leadership term.
func (n *Node) replicate() {
	// A single-node cluster already satisfies the replication quorum.
	if len(n.membership.Peers) == 0 && n.lastIndex() > n.commitIndex {
		signal(n.commitWake)
		return
	}

	// send handles one peer's replication stream, including conflict
	// retries and additional batches without waiting for other peers.
	var send func(int)
	send = func(i int) {
		peer := n.membership.Peers[i]
		n.sending[i] = true

		// Identify the prefix the follower must already contain.
		prev := n.nextIndex[i] - 1
		suffix := n.log[prev+1:]

		// Clone a bounded batch so asynchronous RPCs do not reference
		// mutable log storage that may be appended to or truncated.
		entries := slices.Clone(suffix[:batchSize(suffix)])

		// Capture the current term, prefix and commit index under mu.
		a := AppendArgs{
			Term: n.currentTerm, ClusterID: n.membership.ClusterID, LeaderID: n.membership.ID,
			PrevLogIndex: prev, PrevLogTerm: n.log[prev].Term, Entries: entries, LeaderCommit: n.commitIndex,
		}

		n.wg.Go(func() {
			ctx, cancel := context.WithTimeout(n.ctx, n.RequestTimeout)
			defer cancel()

			// Network I/O runs outside the caller's critical section.
			r, err := n.transport.AppendEntries(ctx, peer, a)
			valid := err == nil && r.VoterID == peer && r.ClusterID == a.ClusterID

			// Higher terms must be observed even if the response
			// belongs to an obsolete replication round.
			// observeTerm requires serial because it may persist metadata.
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

			// Discard stale responses after a leadership or term change.
			// They must not modify a newer leader's replication state.
			if !n.Ready() || n.role != Leader || n.currentTerm != a.Term {
				return
			}

			n.sending[i] = false

			// Failed RPCs are retried by a subsequent replication round.
			if !valid || r.Term != a.Term {
				return
			}

			if !r.Success {
				// The follower's prefix does not match ours.
				// Use its conflict hint or backtrack by one index.
				next := r.ConflictIndex
				if next == 0 || next > prev {
					next = prev
				}

				// Never backtrack into a prefix already confirmed
				// as replicated on this follower.
				if next > n.matchIndex[i] {
					n.nextIndex[i] = next
					send(i)
				}
				return
			}

			// Record successful peer contact and replication progress.
			n.contact[i] = time.Now()
			end := prev + uint64(len(entries))

			if len(entries) > 0 {
				n.matchIndex[i], n.nextIndex[i] = end, end+1

				// Notify advanceCommit that the quorum may have progressed.
				if end > n.commitIndex {
					signal(n.commitWake)
				}
			}

			// Continue immediately if the follower needs more entries
			// or has not received our latest commit index.
			if end < n.lastIndex() || a.LeaderCommit < n.commitIndex {
				send(i)
			}
		})
	}

	// Skip peers with outstanding requests to prevent overlapping
	// replication streams within the same leadership term.
	for i := range n.sending {
		if !n.sending[i] {
			send(i)
		}
	}
}

// AppendEntries handles incoming replication requests and heartbeats.
//
// It verifies the leader's log prefix, reconciles conflicting
// uncommitted entries and advances the follower's commit index.
// Success is returned only after required changes are durable.
func (n *Node) AppendEntries(ctx context.Context, a AppendArgs) (AppendReply, error) {
	// Reject requests from outside the configured cluster.
	if !n.membership.accepts(a.LeaderID, a.ClusterID) {
		return AppendReply{}, errMembership
	}

	// Serialize term changes, log reconciliation and persistence.
	n.serial.Lock()
	defer n.serial.Unlock()
	n.mu.Lock()
	defer n.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}

	// Recognize the leader and step down if necessary.
	// A higher term is persisted before processing its entries.
	if err := n.observeTerm(a.Term, a.LeaderID); err != nil {
		return AppendReply{}, err
	}

	r := AppendReply{Term: n.currentTerm, ClusterID: n.membership.ClusterID, VoterID: n.membership.ID}

	// Reject replication from outdated leaders.
	if a.Term == 0 || a.Term != n.currentTerm {
		return r, nil
	}

	// Current-term leader contact postpones the next election,
	// even when the follower's log requires reconciliation.
	n.resetDeadline()

	prev := a.PrevLogIndex

	// The follower is missing the requested prefix.
	// Tell the leader where our log currently ends.
	if prev > n.lastIndex() {
		r.ConflictIndex = n.lastIndex() + 1
		return r, nil
	}

	// A matching index must also have a matching term.
	// Return the beginning of the conflicting term to accelerate
	// the leader's search for a common log prefix.
	if conflict := n.log[prev].Term; conflict != a.PrevLogTerm {
		r.ConflictIndex = prev
		for r.ConflictIndex > 1 && n.log[r.ConflictIndex-1].Term == conflict {
			r.ConflictIndex--
		}
		return r, nil
	}

	// Validate the complete incoming batch before modifying disk.
	// matched counts the contiguous prefix already present locally.
	matched, term := 0, a.PrevLogTerm
	for i, e := range a.Entries {
		index := prev + uint64(i) + 1

		if !validEntry(e, index, term, a.Term) {
			return r, nil
		}
		term = e.Term

		// Once the matching prefix ends, continue validating the
		// remaining entries without extending matched.
		if i != matched || index > n.lastIndex() {
			continue
		}

		// Identical entries require no additional disk writes.
		if n.log[index] == e {
			matched++
			continue
		}

		// Committed entries must never be overwritten.
		// Different commands at the same index and term also violate
		// Raft's log matching invariant.
		if index <= n.commitIndex || n.log[index].Term == e.Term {
			return r, nil
		}
	}

	// Advance commitment only through the prefix verified by this RPC.
	// Delayed heartbeats cannot establish agreement beyond that prefix.
	// commitIndex must never move backwards.
	end := prev + uint64(len(a.Entries))
	commit := max(n.commitIndex, min(a.LeaderCommit, end))

	// persist() truncates conflicting uncommitted entries, appends the
	// replacement suffix and syncs the log before commit metadata.
	// Advancing commitIndex also wakes the state machine apply worker.
	if matched < len(a.Entries) || commit > n.commitIndex {
		if err := n.persist(commit, a.Entries[matched:]...); err != nil {
			return r, err
		}
	}

	// Acknowledge only after required persistent changes succeed.
	r.Success = true
	return r, nil
}
