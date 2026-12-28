package raft

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// A minimal state machine for testing Raft.
type testStore struct {
	mu   sync.Mutex
	data map[string]string
	idx  uint64
	term uint64
}

func newTestStore() *testStore {
	return &testStore{
		data: make(map[string]string),
	}
}

func (s *testStore) ApplyRaft(
	op string,
	idx, term uint64,
	key, val string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if idx != s.idx+1 {
		return fmt.Errorf("invalid applied index")
	}

	switch OpType(op) {
	case OpSet:
		s.data[key] = val

	case OpDel:
		delete(s.data, key)

	case OpNoop:

	default:
		return fmt.Errorf("invalid operation")
	}

	s.idx = idx
	s.term = term

	return nil
}

func (s *testStore) LastIdx() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.idx
}

func (s *testStore) LastTerm() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.term
}

func (s *testStore) ValidateHistory(entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.idx > uint64(len(entries)) {
		return fmt.Errorf("store ahead of log")
	}

	if s.idx > 0 && entries[s.idx-1].Term != s.term {
		return fmt.Errorf("store term mismatch")
	}

	expected := StateAt(entries[:s.idx])

	if len(expected) != len(s.data) {
		return fmt.Errorf("store contents mismatch")
	}

	for key, val := range expected {
		actual, ok := s.data[key]

		if !ok || actual != val {
			return fmt.Errorf("store contents mismatch")
		}
	}

	return nil
}

func (s *testStore) List() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()

	result := make(map[string]string)

	for key, val := range s.data {
		result[key] = val
	}

	return result
}

// In-memory transport simulates communication between nodes.
type testTransport struct {
	mu    sync.RWMutex
	nodes map[string]*Node
}

func (t *testTransport) getNode(id string) (*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	node := t.nodes[id]

	if node == nil {
		return nil, fmt.Errorf("node unavailable")
	}

	return node, nil
}

func (t *testTransport) RequestVote(
	ctx context.Context,
	peer string,
	args VoteArgs,
) (VoteReply, error) {
	if err := ctx.Err(); err != nil {
		return VoteReply{}, err
	}

	node, err := t.getNode(peer)

	if err != nil {
		return VoteReply{}, err
	}

	return node.RequestVote(args)
}

func (t *testTransport) AppendEntries(
	ctx context.Context,
	peer string,
	args AppendArgs,
) (AppendReply, error) {
	if err := ctx.Err(); err != nil {
		return AppendReply{}, err
	}

	node, err := t.getNode(peer)

	if err != nil {
		return AppendReply{}, err
	}

	return node.AppendEntries(args)
}

// Wait until a condition becomes true.
func eventually(t *testing.T, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for time.Now().Before(deadline) {
		if condition() {
			return
		}

		time.Sleep(20 * time.Millisecond)
	}

	t.Fatal("condition did not become true")
}

func TestCluster(t *testing.T) {
	transport := &testTransport{
		nodes: make(map[string]*Node),
	}

	ids := []string{"A", "B", "C"}

	nodes := make(map[string]*Node)
	stores := make(map[string]*testStore)
	configs := make(map[string]Config)

	for _, id := range ids {
		var peers []string

		for _, peer := range ids {
			if peer != id {
				peers = append(peers, peer)
			}
		}

		cfg := Config{
			ID:        id,
			ClusterID: "test-cluster",
			Peers:     peers,
			StatePath: filepath.Join(t.TempDir(), "raft.json"),
		}

		store := newTestStore()

		node, err := OpenNode(cfg, store, transport)

		if err != nil {
			t.Fatal(err)
		}

		nodes[id] = node
		stores[id] = store
		configs[id] = cfg
		transport.nodes[id] = node

		t.Cleanup(node.Stop)
	}

	for _, node := range nodes {
		node.Start()
	}

	// Find the first leader.
	var leader *Node

	eventually(t, func() bool {
		count := 0

		for _, node := range nodes {
			if node.Status().Role == Leader {
				leader = node
				count++
			}
		}

		return count == 1
	})

	t.Log("initial leader:", leader.id)

	// Submit a command.
	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	_, err := leader.Submit(ctx, Entry{
		Op:  OpSet,
		Key: "name",
		Val: "nexus",
	})

	if err != nil {
		t.Fatal(err)
	}

	// Verify that all three nodes apply the command.
	eventually(t, func() bool {
		for _, store := range stores {
			if store.List()["name"] != "nexus" {
				return false
			}
		}

		return true
	})

	// Shut down the leader.
	oldLeaderID := leader.id
	oldTerm := leader.Status().Term

	leader.Stop()

	transport.mu.Lock()
	delete(transport.nodes, oldLeaderID)
	transport.mu.Unlock()

	// Verify that the remaining nodes elect another leader.
	var newLeader *Node

	eventually(t, func() bool {
		count := 0

		for id, node := range nodes {
			if id == oldLeaderID {
				continue
			}

			status := node.Status()

			if status.Role == Leader && status.Term > oldTerm {
				newLeader = node
				count++
			}
		}

		return count == 1
	})

	t.Log("new leader:", newLeader.id)

	// Write while the old leader is offline.
	ctx2, cancel2 := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel2()

	_, err = newLeader.Submit(ctx2, Entry{
		Op:  OpSet,
		Key: "status",
		Val: "recovered",
	})

	if err != nil {
		t.Fatal(err)
	}

	// Restart the old leader using its existing Raft state.
	// Reuse its state machine to simulate durable KV recovery.
	restarted, err := OpenNode(
		configs[oldLeaderID],
		stores[oldLeaderID],
		transport,
	)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(restarted.Stop)

	transport.mu.Lock()
	transport.nodes[oldLeaderID] = restarted
	transport.mu.Unlock()

	restarted.Start()

	// The restarted node must catch up with the new leader.
	eventually(t, func() bool {
		return stores[oldLeaderID].List()["status"] == "recovered"
	})
}

func TestPersistentVote(t *testing.T) {
	cfg := Config{
		ID:        "A",
		ClusterID: "test-cluster",
		Peers:     []string{"B", "C"},
		StatePath: filepath.Join(t.TempDir(), "raft.json"),
	}

	transport := &testTransport{
		nodes: make(map[string]*Node),
	}

	store := newTestStore()

	node, err := OpenNode(cfg, store, transport)
	if err != nil {
		t.Fatal(err)
	}

	// Vote for B in term 5.
	reply, err := node.RequestVote(VoteArgs{
		ClusterID:   cfg.ClusterID,
		Term:        5,
		CandidateID: "B",
	})

	if err != nil || !reply.VoteGranted {
		t.Fatal("expected vote for B", err)
	}

	node.Stop()

	// Restart using the same persistent state.
	restarted, err := OpenNode(cfg, store, transport)

	if err != nil {
		t.Fatal(err)
	}

	defer restarted.Stop()

	// The node must remember that it voted for B.
	reply, err = restarted.RequestVote(VoteArgs{
		ClusterID:   cfg.ClusterID,
		Term:        5,
		CandidateID: "C",
	})

	if err != nil {
		t.Fatal(err)
	}

	if reply.VoteGranted {
		t.Fatal("node voted twice in the same term")
	}

	if reply.Term != 5 {
		t.Fatal("node forgot its persisted term")
	}
}

func TestRequestVoteRejectsSelf(t *testing.T) {
	cfg := Config{
		ID:        "A",
		ClusterID: "test-cluster",
		Peers:     []string{"B", "C"},
		StatePath: filepath.Join(t.TempDir(), "raft.json"),
	}

	node, err := OpenNode(cfg, newTestStore(), &testTransport{nodes: make(map[string]*Node)})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Stop()

	reply, err := node.RequestVote(VoteArgs{
		ClusterID:   cfg.ClusterID,
		Term:        1,
		CandidateID: "A",
	})
	if err == nil {
		t.Fatal("expected error when CandidateID == n.id")
	}
	if reply.VoteGranted {
		t.Fatal("node must not grant vote to self via RequestVote RPC")
	}
}

func TestAppendEntriesRejectsMalformedEntries(t *testing.T) {
	cases := []struct {
		name  string
		entry Entry
	}{
		{
			name:  "OpSet empty key",
			entry: Entry{Idx: 1, Term: 1, Op: OpSet, Key: "", Val: "v"},
		},
		{
			name:  "OpDel non-empty val",
			entry: Entry{Idx: 1, Term: 1, Op: OpDel, Key: "k", Val: "v"},
		},
		{
			name:  "OpNoop non-empty key",
			entry: Entry{Idx: 1, Term: 1, Op: OpNoop, Key: "k", Val: ""},
		},
		{
			name:  "OpNoop non-empty val",
			entry: Entry{Idx: 1, Term: 1, Op: OpNoop, Key: "", Val: "v"},
		},
		{
			name:  "unknown op",
			entry: Entry{Idx: 1, Term: 1, Op: OpType("BOGUS"), Key: "k", Val: "v"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{
				ID:        "A",
				ClusterID: "test-cluster",
				Peers:     []string{"B", "C"},
				StatePath: filepath.Join(t.TempDir(), "raft.json"),
			}

			node, err := OpenNode(cfg, newTestStore(), &testTransport{nodes: make(map[string]*Node)})
			if err != nil {
				t.Fatal(err)
			}
			defer node.Stop()

			reply, err := node.AppendEntries(AppendArgs{
				ClusterID:    cfg.ClusterID,
				Term:         1,
				LeaderID:     "B",
				PrevLogIndex: 0,
				PrevLogTerm:  0,
				Entries:      []Entry{tc.entry},
			})
			if err == nil {
				t.Fatalf("expected error for %s, got reply=%+v", tc.name, reply)
			}
		})
	}
}

func TestAppendEntriesTruncatesUncommittedConflict(t *testing.T) {
	cfg := Config{
		ID:        "A",
		ClusterID: "test-cluster",
		Peers:     []string{"B", "C"},
		StatePath: filepath.Join(t.TempDir(), "raft.json"),
	}

	store := newTestStore()
	node, err := OpenNode(cfg, store, &testTransport{nodes: make(map[string]*Node)})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Stop()

	// Append index 1 (committed) and index 2 (uncommitted, term 1).
	_, err = node.AppendEntries(AppendArgs{
		ClusterID:    cfg.ClusterID,
		Term:         1,
		LeaderID:     "B",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []Entry{
			{Idx: 1, Term: 1, Op: OpSet, Key: "k1", Val: "v1"},
			{Idx: 2, Term: 1, Op: OpSet, Key: "k2", Val: "old"},
		},
		LeaderCommit: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Conflicting uncommitted suffix at index 2 (term 2) should replace entry 2.
	reply, err := node.AppendEntries(AppendArgs{
		ClusterID:    cfg.ClusterID,
		Term:         2,
		LeaderID:     "C",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries: []Entry{
			{Idx: 2, Term: 2, Op: OpSet, Key: "k2", Val: "new"},
		},
		LeaderCommit: 2,
	})
	if err != nil || !reply.Success {
		t.Fatalf("expected conflict truncation to succeed, err=%v reply=%+v", err, reply)
	}

	data := store.List()
	if data["k1"] != "v1" || data["k2"] != "new" {
		t.Fatalf("unexpected store contents after truncation: %+v", data)
	}

	// Attempting to overwrite committed entry 1 with a different term must fail.
	_, err = node.AppendEntries(AppendArgs{
		ClusterID:    cfg.ClusterID,
		Term:         3,
		LeaderID:     "C",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []Entry{
			{Idx: 1, Term: 3, Op: OpSet, Key: "k1", Val: "corrupt"},
		},
	})
	if err == nil {
		t.Fatal("expected error when overwriting committed entry")
	}
}

func TestRestoreRejectsMalformedEntry(t *testing.T) {
	cfg := Config{
		ID:        "A",
		ClusterID: "test-cluster",
		Peers:     []string{"B", "C"},
		StatePath: filepath.Join(t.TempDir(), "raft.json"),
	}

	state := HardState{
		NodeID:      cfg.ID,
		ClusterID:   cfg.ClusterID,
		CurrentTerm: 1,
		CommitIndex: 1,
		Log: []Entry{
			{Idx: 1, Term: 1, Op: OpType("INVALID"), Key: "k", Val: "v"},
		},
	}

	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}

	if _, err := OpenNode(cfg, newTestStore(), &testTransport{nodes: make(map[string]*Node)}); err == nil {
		t.Fatal("expected OpenNode to reject malformed persisted entry")
	}
}

func TestRestoreReplaysCommittedUnappliedEntries(t *testing.T) {
	cfg := Config{
		ID:        "A",
		ClusterID: "test-cluster",
		Peers:     []string{"B", "C"},
		StatePath: filepath.Join(t.TempDir(), "raft.json"),
	}

	state := HardState{
		NodeID:      cfg.ID,
		ClusterID:   cfg.ClusterID,
		CurrentTerm: 2,
		CommitIndex: 2,
		Log: []Entry{
			{Idx: 1, Term: 1, Op: OpSet, Key: "a", Val: "1"},
			{Idx: 2, Term: 2, Op: OpSet, Key: "b", Val: "2"},
		},
	}

	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.StatePath, raw, 0600); err != nil {
		t.Fatal(err)
	}

	store := newTestStore()
	node, err := OpenNode(cfg, store, &testTransport{nodes: make(map[string]*Node)})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Stop()

	if store.LastIdx() != 2 {
		t.Fatalf("expected lastApplied=2, got %d", store.LastIdx())
	}
	data := store.List()
	if data["a"] != "1" || data["b"] != "2" {
		t.Fatalf("expected replayed entries in store, got %+v", data)
	}
}
