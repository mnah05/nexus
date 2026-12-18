package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"
)

// ApplyStore applies one committed entry in index order.
type ApplyStore interface {
	ApplyRaft(op string, idx, term uint64, key, val string) error
}

// PersistentStore also exposes the recovered history before timers start.
type PersistentStore interface {
	ApplyStore
	ValidateHistory([]WALEntry) error
	LastIdx() uint64
	LastTerm() uint64
	List() map[string]string
}

// OpenNode validates both histories and drains the committed prefix before
// allowing timers, snapshots or HTTP traffic.
func OpenNode(ctx context.Context, id string, peers []string, kv PersistentStore, tr NodeTransport, path string) (*Node, error) {
	m, err := NewMembership(id, peers)
	if err != nil {
		return nil, err
	}
	if kv == nil || (reflect.ValueOf(kv).Kind() == reflect.Pointer && reflect.ValueOf(kv).IsNil()) {
		return nil, errors.New("raft: application store required")
	}
	if len(peers) > 0 && tr == nil {
		return nil, errors.New("raft: peer transport required")
	}
	applied, term := kv.LastIdx(), kv.LastTerm()
	data := kv.List()
	if applied == 0 && (len(data) != 0 || term != 0) {
		return nil, errors.New("raft: invalid empty watermark")
	}
	disk, h, entries, err := openStorage(path, m, applied)
	if err != nil {
		return nil, err
	}
	if applied > 0 && entries[applied-1].Term != term {
		disk.Close()
		return nil, fmt.Errorf("raft: %s KV applied (%d,%d) disagrees with log term %d, commit %d", id, applied, term, entries[applied-1].Term, h.CommitIndex)
	}
	if err := kv.ValidateHistory(entries[:applied]); err != nil {
		disk.Close()
		return nil, err
	}
	if !maps.Equal(StateAt(entries[:applied]), data) {
		disk.Close()
		return nil, errors.New("raft: recovered KV state disagrees with Raft history")
	}
	ctx, cancel := context.WithCancel(ctx)
	n := &Node{
		Config: DefaultConfig(id, m.Peers), membership: m, store: kv, transport: tr, storage: disk,
		currTerm: h.CurrentTerm, votedFor: h.VotedFor, commitIndex: h.CommitIndex, applied: applied, logEntries: entries,
		ctx: ctx, cancel: cancel, changed: make(chan struct{}), applyWake: make(chan struct{}, 1),
		commitWake: make(chan struct{}, 1), proposals: make(chan proposal),
	}
	n.wg.Go(n.applyLoop)
	signal(n.applyWake)
	if err := n.waitApplied(ctx, h.CommitIndex, 0); err != nil {
		n.Close()
		return nil, fmt.Errorf("raft: replay committed entries: %w", err)
	}
	return n, nil
}

// StateAt reconstructs the map for a validated prefix, including compacted keys.
func StateAt(entries []WALEntry) map[string]string {
	data := make(map[string]string)
	for _, e := range entries {
		switch e.Op {
		case OpSet:
			data[e.Key] = e.Val
		case OpDel:
			delete(data, e.Key)
		}
	}
	return data
}

func (n *Node) failLocked(err error) error {
	n.state, n.leaderID = Follower, ""
	n.cancel()
	n.Config.Log.Error("Raft stopped, restart required", "node", n.membership.ID, "term", n.currTerm, "commit", n.commitIndex, "applied", n.applied, "error", err)
	return err
}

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
	return Status{
		ID: n.membership.ID, Peers: slices.Clone(n.membership.Peers), ClusterID: n.membership.ClusterID,
		Role: n.state, LeaderID: n.leaderID, Term: n.currTerm, LastIndex: uint64(len(n.logEntries)), CommitIndex: n.commitIndex,
		AppliedIndex: n.applied, AppliedTerm: n.termAt(n.applied), Writable: writable,
	}
}

// IsLeader reports whether this node currently believes it is the leader.
func (n *Node) IsLeader() bool { return n.Status().Role == Leader }

// LeaderID returns the ID of the current leader, or empty string if unknown.
func (n *Node) LeaderID() string { return n.Status().LeaderID }

// Term returns the node's current Raft term.
func (n *Node) Term() uint64 { return n.Status().Term }

// Ready reports whether the node has not been stopped or failed.
func (n *Node) Ready() bool { return n.ctx.Err() == nil }

func (n *Node) termAt(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	return n.logEntries[index-1].Term
}

// All durable transitions below require serial and mu. Publish the new
// commit point only after the file and containing directory have synced.
func (n *Node) saveLocked(commit uint64) error {
	h := HardState{Version: FormatVersion, NodeID: n.membership.ID, Voters: n.membership.Voters, CurrentTerm: n.currTerm, VotedFor: n.votedFor, CommitIndex: commit}
	n.mu.Unlock()
	err := n.storage.SaveHardState(h)
	n.mu.Lock()
	if err != nil {
		return n.failLocked(err)
	}
	return n.ctx.Err()
}

// observeTermLocked [ALL ROLES -> FOLLOWER] steps down to Follower, clears
// votedFor/leaderID, and persists HardState whenever a higher term is seen.
func (n *Node) observeTermLocked(term uint64) error {
	if !n.Ready() {
		return n.ctx.Err()
	}
	if term <= n.currTerm {
		return nil
	}
	n.currTerm, n.votedFor, n.leaderID, n.state = term, "", "", Follower
	n.notifyLocked()
	return n.saveLocked(n.commitIndex)
}

// appendLocked [LEADER or FOLLOWER] truncates any conflicting suffix from
// first onward and appends+fsyncs entries to .log, then updates logEntries.
func (n *Node) appendLocked(entries []WALEntry) error {
	first := entries[0].Idx
	if first <= n.commitIndex {
		return errors.New("raft: cannot overwrite committed entries")
	}
	replace := first <= uint64(len(n.logEntries))
	n.mu.Unlock()
	var err error
	if replace {
		err = n.storage.TruncateFrom(first)
	}
	if err == nil {
		err = n.storage.Append(entries)
	}
	n.mu.Lock()
	if err != nil {
		return n.failLocked(err)
	}
	if !n.Ready() {
		return n.ctx.Err()
	}
	if replace {
		clear(n.logEntries[first-1:])
	}
	n.logEntries = append(n.logEntries[:first-1], entries...)
	return nil
}

// commitLocked [LEADER or FOLLOWER] advances commitIndex after persisting it
// to HardState, then wakes applyLoop. A leader also wakes peer replicators so
// followers learn the new LeaderCommit on the next AppendEntries.
func (n *Node) commitLocked(index uint64) error {
	if index <= n.commitIndex {
		return nil
	}
	if err := n.saveLocked(index); err != nil {
		return err
	}
	n.commitIndex = index
	signal(n.applyWake)
	if n.state == Leader {
		for _, p := range n.progress {
			signal(p.wake)
		}
	}
	return nil
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (n *Node) notifyLocked() {
	close(n.changed)
	n.changed = make(chan struct{})
}

// applyLoop [ALL ROLES] runs on both leader and followers to apply newly
// committed entries to the KV store (and its WAL) in log order.
func (n *Node) applyLoop() {
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-n.applyWake:
		}
		n.mu.Lock()
		for n.Ready() && n.applied < n.commitIndex {
			e := n.logEntries[n.applied]
			n.mu.Unlock()
			err := n.store.ApplyRaft(string(e.Op), e.Idx, e.Term, e.Key, e.Val)
			n.mu.Lock()
			if err != nil {
				n.failLocked(err)
				break
			}
			n.applied = e.Idx
			n.notifyLocked()
		}
		n.mu.Unlock()
	}
}

// waitApplied [LEADER or startup replay] blocks until index is applied to the
// KV store (or leadership is lost when term != 0).
// A zero term is reserved for startup replay, which does not need leadership.
func (n *Node) waitApplied(ctx context.Context, index, term uint64) error {
	for {
		n.mu.Lock()
		if term != 0 && (n.state != Leader || n.currTerm != term) {
			n.mu.Unlock()
			return ErrNotLeader
		}
		done, changed := n.applied >= index, n.changed
		n.mu.Unlock()
		if done {
			return n.ctx.Err()
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.ctx.Done():
			return n.ctx.Err()
		}
	}
}

// Drain rejects new client proposals while allowing in-flight shutdown to proceed.
func (n *Node) Drain() {
	n.mu.Lock()
	n.draining = true
	n.mu.Unlock()
}

// Close stops all background loops, waits for in-flight RPCs, and closes storage.
func (n *Node) Close() {
	n.mu.Lock()
	n.cancel()
	n.state, n.leaderID = Follower, ""
	n.mu.Unlock()
	n.wg.Wait()
	// Also wait for an inbound RPC that is already persisting state.
	n.serial.Lock()
	defer n.serial.Unlock()
	if n.storage != nil {
		if err := n.storage.Close(); err != nil {
			n.Config.Log.Error("closing Raft log", "error", err)
		}
		n.storage = nil
	}
}
