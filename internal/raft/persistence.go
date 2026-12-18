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
	ValidateHistory([]Entry) error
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
	disk, h, entries, err := load(path, m, applied)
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
		currentTerm: h.CurrentTerm, votedFor: h.VotedFor, commitIndex: h.CommitIndex, lastApplied: applied, log: append([]Entry{{}}, entries...),
		ctx: ctx, cancel: cancel, changed: make(chan struct{}), applyWake: make(chan struct{}, 1),
		commitWake: make(chan struct{}, 1), waiters: make(map[uint64]chan uint64),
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
func StateAt(entries []Entry) map[string]string {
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
	n.role, n.leaderID = Follower, ""
	n.cancel()
	n.Config.Log.Error("Raft stopped, restart required", "node", n.membership.ID, "term", n.currentTerm, "commit", n.commitIndex, "applied", n.lastApplied, "error", err)
	return err
}

// Status returns a point-in-time snapshot of the node's consensus state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	recent := 1
	for _, contact := range n.contact {
		if time.Since(contact) < n.Config.ElectionMaxTime {
			recent++
		}
	}
	writable := n.Ready() && !n.draining && n.role == Leader && n.log[n.lastApplied].Term == n.currentTerm && recent >= n.membership.quorum()
	return Status{
		ID: n.membership.ID, Peers: slices.Clone(n.membership.Peers), ClusterID: n.membership.ClusterID,
		Role: n.role, LeaderID: n.leaderID, Term: n.currentTerm, LastIndex: n.lastIndex(), CommitIndex: n.commitIndex,
		AppliedIndex: n.lastApplied, AppliedTerm: n.log[n.lastApplied].Term, Writable: writable,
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

// observeTerm steps down and persists a higher term before any response.
func (n *Node) observeTerm(term uint64) error {
	if !n.Ready() {
		return n.ctx.Err()
	}
	if term <= n.currentTerm {
		return nil
	}
	n.currentTerm, n.votedFor, n.leaderID, n.role = term, "", "", Follower
	n.notifyLocked()
	return n.persist(n.commitIndex)
}

// persist syncs a changed log suffix before metadata and publishes only durable progress.
func (n *Node) persist(commit uint64, entries ...Entry) error {
	// Caller holds serial and mu. Only serial stays held during disk I/O.
	last := n.lastIndex()
	first := last + 1
	if len(entries) > 0 {
		first = entries[0].Idx
		if first <= n.commitIndex || first > last+1 {
			return errors.New("raft: invalid suffix replacement")
		}
		last = entries[len(entries)-1].Idx
	}
	if commit < n.commitIndex || commit > last {
		return errors.New("raft: invalid commit index")
	}
	h := HardState{Version: FormatVersion, NodeID: n.membership.ID, Voters: n.membership.Voters, CurrentTerm: n.currentTerm, VotedFor: n.votedFor, CommitIndex: commit}
	replace := first <= n.lastIndex()
	// Term and vote updates are persisted separately before any append in that term.
	metadata := len(entries) == 0 || commit != n.commitIndex
	n.mu.Unlock()
	var err error
	if replace {
		err = n.storage.TruncateFrom(first)
	}
	if err == nil && len(entries) > 0 {
		err = n.storage.Append(entries)
	}
	if err == nil && metadata {
		err = n.storage.SaveHardState(h)
	}
	n.mu.Lock()
	if err != nil {
		return n.failLocked(err)
	}
	if !n.Ready() {
		return n.ctx.Err()
	}
	if replace {
		clear(n.log[first:])
	}
	n.log = append(n.log[:first], entries...)
	if commit > n.commitIndex {
		n.commitIndex = commit
		signal(n.applyWake)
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
	if n.role != Leader {
		for idx, done := range n.waiters {
			done <- 0
			delete(n.waiters, idx)
		}
	} else if done := n.waiters[n.lastApplied]; done != nil {
		done <- n.lastApplied
		delete(n.waiters, n.lastApplied)
	}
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
		for n.Ready() && n.lastApplied < n.commitIndex {
			e := n.log[n.lastApplied+1]
			n.mu.Unlock()
			err := n.store.ApplyRaft(string(e.Op), e.Idx, e.Term, e.Key, e.Val)
			n.mu.Lock()
			if err != nil {
				n.failLocked(err)
				break
			}
			n.lastApplied = e.Idx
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
		if term != 0 && (n.role != Leader || n.currentTerm != term) {
			n.mu.Unlock()
			return ErrNotLeader
		}
		done, changed := n.lastApplied >= index, n.changed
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
	n.role, n.leaderID = Follower, ""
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
