package raft

import (
	"context"
	"fmt"
	"time"
)

// validEntry checks structural and operation invariants for a Raft log entry.
func validEntry(entry Entry) bool {
	if entry.Idx == 0 || entry.Term == 0 {
		return false
	}

	switch entry.Op {
	case OpSet:
		return entry.Key != ""
	case OpDel:
		return entry.Key != "" && entry.Val == ""
	case OpNoop:
		return entry.Key == "" && entry.Val == ""
	default:
		return false
	}
}

// termAt returns the term of an entry at a given index.
// Index 0 represents the beginning of an empty log.
// Caller must hold n.mu.
func (n *Node) termAt(index uint64) uint64 {
	if index == 0 || index > uint64(len(n.log)) {
		return 0
	}

	return n.log[index-1].Term
}

// AppendEntries handles incoming replication requests and heartbeats from the leader.
//
// A single RPC serves three purposes depending on what the leader sends:
//  1. Heartbeat (len(args.Entries) == 0): resets the election timer so the follower
//     does not start an election.
//  2. Log replication (len(args.Entries) > 0): verifies log consistency at PrevLogIndex,
//     replaces any conflicting uncommitted suffix, and appends new entries to n.log.
//  3. Commit & apply (args.LeaderCommit > n.commitIndex): advances n.commitIndex and
//     applies newly committed entries to the KV store (can happen during a heartbeat
//     or a subsequent replication RPC).
func (n *Node) AppendEntries(args AppendArgs) (AppendReply, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	reply := AppendReply{
		ClusterID: n.clusterID,
		VoterID:   n.id,
		Term:      n.currTerm,
	}

	if n.fatalErr != nil {
		return reply, n.fatalErr
	}

	if n.ctx.Err() != nil {
		return reply, n.ctx.Err()
	}

	// Reject requests from unknown nodes or ourselves.
	if args.ClusterID != n.clusterID ||
		!n.isMember(args.LeaderID) ||
		args.LeaderID == n.id {
		return reply, fmt.Errorf("invalid leader")
	}

	// Case 1: Stale leader. Reject with Success=false so the sender steps down.
	if args.Term < n.currTerm {
		return reply, nil
	}

	// Case 2: Valid leader (higher term, or same term while we were Candidate/Leader).
	// Step down to Follower and record the new term before resetting the timer.
	if args.Term > n.currTerm || n.role != Follower {
		if err := n.becomeFollower(args.Term); err != nil {
			return reply, err
		}
	}

	// Heartbeat effect: recognizing the current leader resets our election deadline,
	// even if the log check below fails or args.Entries is empty.
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	reply.Term = n.currTerm

	// Case 3: Log consistency check failed (follower is missing PrevLogIndex or has
	// a different term there). Return Success=false so the leader backs up nextIndex.
	if args.PrevLogIndex > n.lastLogIndex() {
		return reply, nil
	}

	if n.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		return reply, nil
	}

	// Validate incoming entries before modifying our log.
	// Note: for pure heartbeats (len(args.Entries) == 0), this loop and the
	// conflict/append loop below are skipped completely.
	previousTerm := args.PrevLogTerm

	for i, entry := range args.Entries {
		expectedIndex := args.PrevLogIndex + uint64(i) + 1

		if !validEntry(entry) ||
			entry.Idx != expectedIndex ||
			entry.Term < previousTerm ||
			entry.Term > args.Term {
			return reply, fmt.Errorf("invalid log entry")
		}

		previousTerm = entry.Term
	}

	changed := false

	// Case 4: Log replication (skipped on empty heartbeats).
	// Walk incoming entries: skip matching ones, truncate any conflicting
	// uncommitted suffix, and append the remaining entries from the leader.
	// Entries written here are only in n.log; they are not applied to the store yet.
	for i, entry := range args.Entries {
		index := entry.Idx

		if index <= n.lastLogIndex() {
			existing := n.log[index-1]

			if existing.Term == entry.Term {
				// Identical index and term must identify the same command.
				if existing != entry {
					return reply, fmt.Errorf("log identity conflict")
				}

				continue
			}

			// Committed entries must never be overwritten.
			if index <= n.commitIndex {
				return reply, fmt.Errorf(
					"attempt to overwrite committed entry",
				)
			}

			// Remove the conflicting entry and everything after it.
			clear(n.log[index-1:])
			n.log = n.log[:index-1]
		}

		// Append the remaining entries from the leader.
		// Request 1 (replication): this marks changed=true so n.log is persisted
		// to disk before replying Success=true, while n.commitIndex stays unchanged
		// until a majority acknowledges and the leader sends a higher LeaderCommit.
		n.log = append(n.log, args.Entries[i:]...)
		changed = true
		break
	}

	// Case 5: Commit advancement (runs on both heartbeats and replication RPCs).
	// Request 2 (next heartbeat or write): once a majority has persisted an entry,
	// the leader raises args.LeaderCommit. When args.LeaderCommit > n.commitIndex,
	// we advance n.commitIndex, mark changed=true to persist it, and then apply
	// those entries to the KV store below.
	// Capped at lastMatched so a lagging follower never commits unverified entries.
	lastMatched := args.PrevLogIndex + uint64(len(args.Entries))

	if args.LeaderCommit > n.commitIndex {
		newCommit := min(args.LeaderCommit, lastMatched)

		if newCommit > n.commitIndex {
			n.commitIndex = newCommit
			changed = true
		}
	}

	// Persist any log appends/truncations and/or commitIndex update to disk
	// before replying Success=true or applying to the KV store.
	if changed {
		if err := n.persist(); err != nil {
			n.failLocked(err)
			return reply, err
		}
	}

	// Case 6: Apply newly committed entries (n.lastApplied < n.commitIndex)
	// in index order to the KV store.
	if err := n.applyCommitted(); err != nil {
		n.failLocked(err)
		return reply, err
	}

	reply.Success = true

	return reply, nil
}

// replicateToPeer sends entries to an individual follower.
func (n *Node) replicateToPeer(peer string) {
	n.mu.Lock()

	if n.role != Leader || n.ctx.Err() != nil {
		n.mu.Unlock()
		return
	}

	next := n.nextIndex[peer]

	if next == 0 {
		next = 1
	}

	prevIndex := next - 1

	// Send one entry at a time to keep RPC sizes bounded.
	// We can introduce batching later.
	//IMPORTANT:this is where missing logs goes to new nodes at every heatbeat
	var entries []Entry

	if next <= n.lastLogIndex() {
		entries = []Entry{n.log[next-1]}
	}

	args := AppendArgs{
		ClusterID:    n.clusterID,
		Term:         n.currTerm,
		LeaderID:     n.id,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  n.termAt(prevIndex),
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	}

	n.mu.Unlock()

	// Never perform network operations while holding n.mu.
	ctx, cancel := context.WithTimeout(n.ctx, rpcTimeout)
	defer cancel()

	reply, err := n.transport.AppendEntries(ctx, peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if n.ctx.Err() != nil {
		return
	}

	if reply.ClusterID != n.clusterID ||
		reply.VoterID != peer {
		return
	}

	// A higher term means we are no longer the leader.
	if reply.Term > n.currTerm {
		if err := n.becomeFollower(reply.Term); err != nil {
			return
		}

		return
	}

	// Ignore responses belonging to an old leadership term.
	if n.role != Leader ||
		n.currTerm != args.Term ||
		reply.Term != n.currTerm {
		return
	}

	if reply.Success {
		// The follower now matches our log through this index.
		matched := args.PrevLogIndex + uint64(len(args.Entries))

		if matched > n.matchIndex[peer] {
			n.matchIndex[peer] = matched
		}

		n.nextIndex[peer] = n.matchIndex[peer] + 1

		n.advanceCommitIndex()
	} else {
		// The follower's log does not match ours.
		// Move backward and retry during the next round.
		if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
	}
}

// advanceCommitIndex checks whether a majority has replicated
// an entry belonging to the current term.
// Caller must hold n.mu.
func (n *Node) advanceCommitIndex() {
	if n.role != Leader || n.ctx.Err() != nil {
		return
	}

	for index := n.lastLogIndex(); index > n.commitIndex; index-- {
		// A leader can directly commit only entries
		// belonging to its current term.
		if n.termAt(index) != n.currTerm {
			continue
		}

		// The leader already has its own entry.
		count := 1

		for _, peer := range n.peers {
			if n.matchIndex[peer] >= index {
				count++
			}
		}

		if count < n.majority() {
			continue
		}

		// Majority reached: mark everything up to index as committed.
		// On the next heartbeat or replication RPC, the leader sends this
		// commitIndex as LeaderCommit so followers apply it too.
		n.commitIndex = index

		// Save commitIndex to disk before applying to the KV store.
		if err := n.persist(); err != nil {
			n.failLocked(err)
			return
		}

		if err := n.applyCommitted(); err != nil {
			n.failLocked(err)
			return
		}

		return
	}
}

// sendHeartbeats performs a replication round.
//
// If a follower is caught up, it receives an empty
// AppendEntries request, which acts as a heartbeat.
func (n *Node) sendHeartbeats() {
	n.mu.Lock()

	if n.role != Leader || n.ctx.Err() != nil {
		n.mu.Unlock()
		return
	}

	// Also handles single-node clusters.
	n.advanceCommitIndex()

	n.mu.Unlock()

	for _, peer := range n.peers {
		n.mu.Lock()

		// Allow only one outstanding replication RPC per peer.
		if n.role != Leader ||
			n.ctx.Err() != nil ||
			n.replicating[peer] {
			n.mu.Unlock()
			continue
		}

		n.replicating[peer] = true
		n.wg.Add(1)

		n.mu.Unlock()

		go func(peer string) {
			defer n.wg.Done()

			defer func() {
				n.mu.Lock()
				n.replicating[peer] = false
				n.mu.Unlock()
			}()

			n.replicateToPeer(peer)
		}(peer)
	}
}

// Submit accepts a client command and waits until it
// has been committed and applied.
func (n *Node) Submit(
	ctx context.Context,
	entry Entry,
) (uint64, error) {
	n.mu.Lock()

	if n.fatalErr != nil {
		err := n.fatalErr
		n.mu.Unlock()
		return 0, err
	}

	if n.ctx.Err() != nil {
		n.mu.Unlock()
		return 0, n.ctx.Err()
	}

	if ctx.Err() != nil {
		n.mu.Unlock()
		return 0, ctx.Err()
	}

	if n.role != Leader {
		n.mu.Unlock()
		return 0, ErrNotLeader
	}

	if entry.Op != OpSet && entry.Op != OpDel {
		n.mu.Unlock()
		return 0, fmt.Errorf("invalid client operation")
	}

	if entry.Key == "" {
		n.mu.Unlock()
		return 0, fmt.Errorf("empty key")
	}

	if entry.Op == OpDel {
		entry.Val = ""
	}

	// Assign the command its Raft index and term.
	entry.Idx = n.lastLogIndex() + 1
	entry.Term = n.currTerm

	n.log = append(n.log, entry)

	if err := n.persist(); err != nil {
		n.failLocked(err)
		n.mu.Unlock()
		return 0, err
	}

	// Immediately commit if this is a single-node cluster.
	n.advanceCommitIndex()

	n.mu.Unlock()

	// Wait for the background replication loop to commit it.
	// Polling is intentionally simple for our first version.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()

	for {
		n.mu.Lock()

		if n.fatalErr != nil {
			err := n.fatalErr
			n.mu.Unlock()
			return 0, err
		}

		// Confirm that this exact command was committed.
		if entry.Idx <= n.lastApplied &&
			entry.Idx <= n.lastLogIndex() &&
			n.log[entry.Idx-1] == entry {
			n.mu.Unlock()
			return entry.Idx, nil
		}

		// Leadership changed before our command was committed.
		if n.role != Leader ||
			n.currTerm != entry.Term {
			n.mu.Unlock()
			return 0, ErrNotLeader
		}

		n.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, ctx.Err()

		case <-n.ctx.Done():
			return 0, n.ctx.Err()

		case <-timeout.C:
			return 0, ErrNoQuorum

		case <-ticker.C:
			// Check again.
		}
	}
}
