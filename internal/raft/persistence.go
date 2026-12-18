package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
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
	ctx, cancel := context.WithCancelCause(ctx)
	n := &Node{
		ElectionMinTime: 300 * time.Millisecond, ElectionMaxTime: 500 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond, RequestTimeout: DefaultRequestTimeout,
		membership: m, store: kv, transport: tr, storage: disk,
		currentTerm: h.CurrentTerm, votedFor: h.VotedFor, commitIndex: h.CommitIndex, lastApplied: applied, log: append([]Entry{{}}, entries...),
		ctx: ctx, cancel: cancel, applyWake: make(chan struct{}, 1),
		commitWake: make(chan struct{}, 1), submissions: make(chan func()), waiters: make(map[uint64]chan uint64),
	}
	var replay chan uint64
	if applied < h.CommitIndex {
		replay = make(chan uint64, 1)
		n.waiters[h.CommitIndex] = replay
		signal(n.applyWake)
	}
	n.wg.Go(n.apply)
	if replay != nil {
		select {
		case <-replay:
		case <-ctx.Done():
		}
	}
	if err := context.Cause(ctx); err != nil {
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

// observeTerm steps down for a higher term or the current leader and releases displaced clients.
func (n *Node) observeTerm(term uint64, leader string) error {
	if !n.Ready() {
		return n.ctx.Err()
	}
	if term == 0 || term < n.currentTerm || term == n.currentTerm && leader == "" {
		return nil
	}
	if n.role == Leader {
		for _, done := range n.waiters {
			close(done)
		}
		clear(n.waiters)
		if leader == "" {
			n.resetDeadline()
		}
	}
	n.role, n.leaderID = Follower, leader
	if term == n.currentTerm {
		return nil
	}
	n.currentTerm, n.votedFor = term, ""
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

// apply delivers the committed prefix to the KV in order and wakes each index's waiter.
func (n *Node) apply() {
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
			if done := n.waiters[e.Idx]; done != nil {
				done <- e.Idx
				delete(n.waiters, e.Idx)
			}
		}
		n.mu.Unlock()
	}
}
