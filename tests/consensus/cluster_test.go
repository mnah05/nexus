package consensus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testCluster struct {
	t       *testing.T
	members []Member
	dirs    map[string]string
	nodes   map[string]*Node
	stores  map[string]*memStore
}

func allocFreeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func newTestCluster(t *testing.T, count int) *testCluster {
	t.Helper()
	members := make([]Member, count)
	dirs := make(map[string]string, count)
	for i := range count {
		id := fmt.Sprintf("node%d", i+1)
		members[i] = Member{
			ID:       id,
			HTTPAddr: allocFreeAddr(t),
			RaftAddr: allocFreeAddr(t),
		}
		dirs[id] = filepath.Join(t.TempDir(), id)
	}
	tc := &testCluster{
		t:       t,
		members: members,
		dirs:    dirs,
		nodes:   make(map[string]*Node, count),
		stores:  make(map[string]*memStore, count),
	}
	t.Cleanup(func() {
		for _, n := range tc.nodes {
			if n != nil {
				_ = n.Close()
			}
		}
	})
	return tc
}

func (tc *testCluster) startNode(id string, bootstrap bool, threshold uint64) *Node {
	tc.t.Helper()
	m, ok := MemberByID(tc.members, id)
	if !ok {
		tc.t.Fatalf("unknown node %s", id)
	}
	// Simulate rebuilding a fresh local KV store on startup from Raft snapshot + log replay.
	st := newMemStore()
	cfg := Config{
		NodeID:             m.ID,
		HTTPAddr:           m.HTTPAddr,
		RaftAddr:           m.RaftAddr,
		DataDir:            tc.dirs[id],
		Bootstrap:          bootstrap,
		Members:            tc.members,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		CommitTimeout:      10 * time.Millisecond,
		LeaderLeaseTimeout: 50 * time.Millisecond,
		SnapshotInterval:   10 * time.Minute,
		SnapshotThreshold:  threshold,
		ApplyTimeout:       3 * time.Second,
		LogOutput:          io.Discard,
	}
	n, err := OpenNode(cfg, st)
	if err != nil {
		tc.t.Fatalf("OpenNode(%s): %v", id, err)
	}
	tc.nodes[id] = n
	tc.stores[id] = st
	return n
}

func (tc *testCluster) startAll(threshold uint64) {
	tc.t.Helper()
	for i, m := range tc.members {
		tc.startNode(m.ID, i == 0, threshold)
	}
}

func (tc *testCluster) stopNode(id string) {
	tc.t.Helper()
	if n := tc.nodes[id]; n != nil {
		_ = n.Close()
		tc.nodes[id] = nil
	}
}

func (tc *testCluster) waitLeader(timeout time.Duration) *Node {
	tc.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*Node
		for _, n := range tc.nodes {
			if n != nil && n.IsLeader() {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(15 * time.Millisecond)
	}
	tc.t.Fatal("timed out waiting for single elected leader")
	return nil
}

func (tc *testCluster) followerOf(leader *Node) *Node {
	tc.t.Helper()
	for _, n := range tc.nodes {
		if n != nil && n.cfg.NodeID != leader.cfg.NodeID {
			return n
		}
	}
	tc.t.Fatal("no follower available")
	return nil
}

func (tc *testCluster) waitConverged(want map[string]string, ids ...string) {
	tc.t.Helper()
	if len(ids) == 0 {
		for id, n := range tc.nodes {
			if n != nil {
				ids = append(ids, id)
			}
		}
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		allMatch := true
		for _, id := range ids {
			if !maps.Equal(tc.stores[id].snapshotMap(), want) {
				allMatch = false
				break
			}
		}
		if allMatch {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, id := range ids {
		got := tc.stores[id].snapshotMap()
		if !maps.Equal(got, want) {
			tc.t.Fatalf("node %s did not converge: got %d keys, want %d keys", id, len(got), len(want))
		}
	}
}

func TestThreeNodeClusterReplicationFailoverAndRecovery(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.startAll(10000)

	// 1. One leader elected.
	leader := tc.waitLeader(6 * time.Second)

	// Follower writes fail with ErrNotLeader and map leader HTTP address.
	follower := tc.followerOf(leader)
	if _, err := follower.Submit(context.Background(), Command{Op: OpSet, Key: "blocked", Value: "1"}); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader on follower, got %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if follower.LeaderHTTPAddr() == leader.cfg.HTTPAddr {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got := follower.LeaderHTTPAddr(); got != leader.cfg.HTTPAddr {
		t.Fatalf("follower leader HTTP addr = %q, want %q", got, leader.cfg.HTTPAddr)
	}

	// 2. Write 1,000 keys -> all nodes converge identically.
	want := make(map[string]string, 1000)
	for i := range 1000 {
		k := fmt.Sprintf("key-%04d", i)
		v := fmt.Sprintf("val-%04d", i)
		if _, err := leader.Submit(context.Background(), Command{Op: OpSet, Key: k, Value: v}); err != nil {
			t.Fatalf("submit %s failed: %v", k, err)
		}
		want[k] = v
	}
	tc.waitConverged(want)

	// 3. Kill one follower -> writes continue.
	downFollowerID := follower.cfg.NodeID
	tc.stopNode(downFollowerID)
	if _, err := leader.Submit(context.Background(), Command{Op: OpSet, Key: "during_outage", Value: "ok"}); err != nil {
		t.Fatalf("write with 1 follower down failed: %v", err)
	}
	want["during_outage"] = "ok"

	// 4. Restart follower -> automatically catches up (rebuilding from fresh store).
	tc.startNode(downFollowerID, false, 10000)
	tc.waitConverged(want)

	// 5. Kill leader -> new leader elected and repeated elections preserve nonconsecutive KV indexes.
	oldLeaderID := leader.cfg.NodeID
	tc.stopNode(oldLeaderID)
	newLeader := tc.waitLeader(6 * time.Second)
	if newLeader.cfg.NodeID == oldLeaderID {
		t.Fatal("expected a different leader after stopping old leader")
	}
	if _, err := newLeader.Submit(context.Background(), Command{Op: OpSet, Key: "after_failover", Value: "yes"}); err != nil {
		t.Fatalf("write after failover failed: %v", err)
	}
	want["after_failover"] = "yes"

	// Delete a key and restart entire cluster -> deleted key stays absent, acknowledged data survives.
	if _, err := newLeader.Submit(context.Background(), Command{Op: OpDel, Key: "key-0000"}); err != nil {
		t.Fatalf("del failed: %v", err)
	}
	delete(want, "key-0000")

	tc.startNode(oldLeaderID, false, 10000)
	tc.waitConverged(want)

	// Force second failover so multiple leader NOOPs occur between commands.
	prevLeaderID := newLeader.cfg.NodeID
	tc.stopNode(prevLeaderID)
	thirdLeader := tc.waitLeader(6 * time.Second)
	if _, err := thirdLeader.Submit(context.Background(), Command{Op: OpSet, Key: "after_second_failover", Value: "ok"}); err != nil {
		t.Fatalf("write after second failover failed: %v", err)
	}
	want["after_second_failover"] = "ok"
	tc.startNode(prevLeaderID, false, 10000)
	tc.waitConverged(want)

	// 6. Kill two nodes -> no successful new writes.
	var survivingID string
	stopped := 0
	for _, m := range tc.members {
		if stopped < 2 {
			tc.stopNode(m.ID)
			stopped++
		} else {
			survivingID = m.ID
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	_, err := tc.nodes[survivingID].Submit(ctx, Command{Op: OpSet, Key: "no_quorum", Value: "bad"})
	cancel()
	if err == nil {
		t.Fatal("expected write with 2 nodes down (no quorum) to fail")
	}

	// 7. Restart entire cluster -> acknowledged data survives, deleted key remains absent.
	tc.stopNode(survivingID)
	for _, m := range tc.members {
		tc.startNode(m.ID, true, 10000) // HasExistingState must prevent re-bootstrap
	}
	restartedLeader := tc.waitLeader(6 * time.Second)
	// Barrier forces leader NOOP commitment so restarted nodes replay committed log entries.
	if err := restartedLeader.Barrier(3 * time.Second); err != nil {
		t.Fatalf("barrier after cluster restart failed: %v", err)
	}
	tc.waitConverged(want)
	for _, m := range tc.members {
		if _, exists := tc.stores[m.ID].snapshotMap()["key-0000"]; exists {
			t.Fatalf("deleted key-0000 reappeared on %s after restart", m.ID)
		}
	}
}

func TestSnapshotCompactionAndOutdatedFollowerCatchup(t *testing.T) {
	tc := newTestCluster(t, 3)
	tc.startAll(10000)

	leader := tc.waitLeader(6 * time.Second)
	follower := tc.followerOf(leader)
	outdatedID := follower.cfg.NodeID

	// Seed initial state so follower has earlier entries.
	want := make(map[string]string)
	for i := range 20 {
		k := fmt.Sprintf("pre-%d", i)
		if _, err := leader.Submit(context.Background(), Command{Op: OpSet, Key: k, Value: "v"}); err != nil {
			t.Fatal(err)
		}
		want[k] = "v"
	}
	tc.waitConverged(want)

	// Stop one follower, write many more keys, and force snapshot to compact old logs.
	tc.stopNode(outdatedID)
	for i := range 200 {
		k := fmt.Sprintf("post-%d", i)
		if _, err := leader.Submit(context.Background(), Command{Op: OpSet, Key: k, Value: "v"}); err != nil {
			t.Fatal(err)
		}
		want[k] = "v"
	}
	meta, err := leader.Snapshot()
	if err != nil {
		t.Fatalf("leader.Snapshot failed: %v", err)
	}
	if meta.Index == 0 {
		t.Fatal("expected non-zero snapshot index")
	}

	// Verify snapshot file exists under leader's snapshots directory.
	entries, err := os.ReadDir(filepath.Join(tc.dirs[leader.cfg.NodeID], SnapshotsDir))
	if err != nil || len(entries) == 0 {
		t.Fatalf("expected snapshot artifact on disk, entries=%v err=%v", entries, err)
	}

	// Verify logs were compacted by checking status and restarting outdated follower.
	st := leader.Status()
	if st.LastSnapshotIndex < meta.Index {
		t.Fatalf("LastSnapshotIndex = %d, want >= %d", st.LastSnapshotIndex, meta.Index)
	}

	// Outdated follower restarts fresh and catches up via snapshot installation.
	tc.startNode(outdatedID, false, 10000)
	tc.waitConverged(want)
}

func TestNodeStorageFailureStopsServing(t *testing.T) {
	dataDir := t.TempDir()
	st := newMemStore()
	n, err := OpenNode(Config{
		NodeID:             "node1",
		HTTPAddr:           allocFreeAddr(t),
		RaftAddr:           allocFreeAddr(t),
		DataDir:            dataDir,
		Bootstrap:          true,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		CommitTimeout:      10 * time.Millisecond,
		LeaderLeaseTimeout: 50 * time.Millisecond,
		LogOutput:          io.Discard,
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !n.IsLeader() {
		time.Sleep(10 * time.Millisecond)
	}
	if !n.IsLeader() {
		t.Fatal("single node did not become leader")
	}

	st.mu.Lock()
	st.failNext = errors.New("simulated I/O error")
	st.mu.Unlock()

	if _, err := n.Submit(context.Background(), Command{Op: OpSet, Key: "boom", Value: "1"}); err == nil {
		t.Fatal("expected Submit to fail on storage error")
	}
	if n.Ready() {
		t.Fatal("expected Ready() == false after fatal storage error")
	}
	if status := n.Status(); !status.Unavailable || status.Writable {
		t.Fatalf("expected unavailable & non-writable status, got %+v", status)
	}
}
