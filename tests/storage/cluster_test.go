package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

const clusterWaitTimeout = 8 * time.Second

// rpcGate blocks selected directed Raft HTTP RPC edges (from -> to).
type rpcGate struct {
	mu      sync.RWMutex
	blocked map[string]map[string]bool
}

func newRPCGate() *rpcGate {
	return &rpcGate{
		blocked: make(map[string]map[string]bool),
	}
}

func (g *rpcGate) setBlocked(from, to string, block bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !block {
		if m := g.blocked[from]; m != nil {
			delete(m, to)
		}
		return
	}
	if g.blocked[from] == nil {
		g.blocked[from] = make(map[string]bool)
	}
	g.blocked[from][to] = true
}

func (g *rpcGate) partition(groupA, groupB []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, a := range groupA {
		for _, b := range groupB {
			if g.blocked[a] == nil {
				g.blocked[a] = make(map[string]bool)
			}
			if g.blocked[b] == nil {
				g.blocked[b] = make(map[string]bool)
			}
			g.blocked[a][b] = true
			g.blocked[b][a] = true
		}
	}
}

func (g *rpcGate) heal() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.blocked = make(map[string]map[string]bool)
}

func (g *rpcGate) isBlocked(from, to string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return g.blocked[from][to]
}

type clusterNode struct {
	mu        sync.Mutex
	id        string
	base      string
	dbPath    string
	raftPath  string
	clusterID string
	peers     []string

	kv       *KV
	rn       *raft.Node
	server   *http.Server
	listener net.Listener
	running  bool
}

func (n *clusterNode) isRunning() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.running
}

func (n *clusterNode) getServices() (*KV, *raft.Node, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.kv, n.rn, n.running
}

type testCluster struct {
	t      *testing.T
	gate   *rpcGate
	nodes  []*clusterNode
	byID   map[string]*clusterNode
	client *http.Client
}

type raftStatusResp struct {
	ID           string   `json:"id"`
	Role         string   `json:"role"`
	Term         uint64   `json:"term"`
	Leader       string   `json:"leader"`
	Peers        []string `json:"peers"`
	ClusterID    string   `json:"cluster_id"`
	Writable     bool     `json:"writable"`
	LastIndex    uint64   `json:"last_index"`
	CommitIndex  uint64   `json:"commit_index"`
	AppliedIndex uint64   `json:"applied_index"`
	AppliedTerm  uint64   `json:"applied_term"`
}

func newTestCluster(t *testing.T, count int) *testCluster {
	t.Helper()
	if count <= 0 {
		t.Fatalf("cluster count must be positive, got %d", count)
	}

	listeners := make([]net.Listener, count)
	ids := make([]string, count)
	for i := range count {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for j := range i {
				_ = listeners[j].Close()
			}
			t.Fatalf("listen loopback ephemeral port: %v", err)
		}
		listeners[i] = ln
		ids[i] = ln.Addr().String()
	}

	c := &testCluster{
		t:      t,
		gate:   newRPCGate(),
		nodes:  make([]*clusterNode, count),
		byID:   make(map[string]*clusterNode, count),
		client: &http.Client{Timeout: 4 * time.Second},
	}

	dir := t.TempDir()
	for i, id := range ids {
		var peers []string
		for j, other := range ids {
			if j != i {
				peers = append(peers, other)
			}
		}
		m, err := raft.NewMembership(id, peers)
		if err != nil {
			for _, ln := range listeners {
				_ = ln.Close()
			}
			t.Fatalf("raft.NewMembership(%s): %v", id, err)
		}
		base := filepath.Join(dir, fmt.Sprintf("node-%d", i))
		n := &clusterNode{
			id:        m.ID,
			base:      base,
			dbPath:    base + ".db",
			raftPath:  base + ".raft",
			clusterID: m.ClusterID,
			peers:     m.Peers,
			listener:  listeners[i],
		}
		c.nodes[i] = n
		c.byID[n.id] = n
	}

	t.Cleanup(c.closeAll)
	return c
}

func (c *testCluster) wrapWithGate(selfID string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/raft/request-vote" || r.URL.Path == "/raft/append-entries" {
			raw, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, "read body failed", http.StatusInternalServerError)
				return
			}
			_ = r.Body.Close()
			r.Body = io.NopCloser(bytes.NewReader(raw))

			var header struct {
				CandidateID string `json:"candidate_id"`
				LeaderID    string `json:"leader_id"`
			}
			if json.Unmarshal(raw, &header) == nil {
				sender := header.CandidateID
				if sender == "" {
					sender = header.LeaderID
				}
				if sender != "" && c.gate.isBlocked(sender, selfID) {
					http.Error(w, "partitioned", http.StatusServiceUnavailable)
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (c *testCluster) startNode(n *clusterNode) {
	c.t.Helper()

	kv, err := NewKV(n.dbPath)
	if err != nil {
		c.t.Fatalf("NewKV(%s): %v", n.dbPath, err)
	}

	cfg := raft.Config{
		ID:        n.id,
		ClusterID: n.clusterID,
		Peers:     append([]string(nil), n.peers...),
		StatePath: n.raftPath,
	}
	transport := raft.NewHTTPTransport(raft.DefaultRequestTimeout)
	rn, err := raft.OpenNode(cfg, kv, transport)
	if err != nil {
		_ = kv.Close()
		c.t.Fatalf("raft.OpenNode(%s): %v", n.id, err)
	}

	ln := n.listener
	if ln == nil {
		deadline := time.Now().Add(2 * time.Second)
		for {
			ln, err = net.Listen("tcp", n.id)
			if err == nil || time.Now().After(deadline) {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if err != nil {
			rn.Close()
			_ = kv.Close()
			c.t.Fatalf("rebind listener %s: %v", n.id, err)
		}
	}

	srv := &http.Server{
		Addr:              n.id,
		Handler:           c.wrapWithGate(n.id, NewRouter(kv, rn)),
		ReadHeaderTimeout: 5 * time.Second,
	}

	n.mu.Lock()
	n.kv = kv
	n.rn = rn
	n.server = srv
	n.listener = ln
	n.running = true
	n.mu.Unlock()

	go func() {
		_ = srv.Serve(ln)
	}()
	rn.Start()
}

func (c *testCluster) startAll() {
	c.t.Helper()
	for _, n := range c.nodes {
		c.startNode(n)
	}
}

func (c *testCluster) stopNode(id string) {
	c.t.Helper()
	n := c.byID[id]
	if n == nil {
		c.t.Fatalf("unknown node %s", id)
	}

	n.mu.Lock()
	if !n.running {
		ln := n.listener
		n.listener = nil
		n.mu.Unlock()
		if ln != nil {
			_ = ln.Close()
		}
		return
	}
	kv := n.kv
	rn := n.rn
	srv := n.server
	n.kv = nil
	n.rn = nil
	n.server = nil
	n.listener = nil
	n.running = false
	n.mu.Unlock()

	if rn != nil {
		rn.Drain()
	}
	if srv != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := srv.Shutdown(ctx); err != nil {
			_ = srv.Close()
		}
		cancel()
	}
	if rn != nil {
		rn.Close()
	}
	if kv != nil {
		if err := kv.Close(); err != nil {
			c.t.Fatalf("kv.Close(%s): %v", id, err)
		}
	}
}

func (c *testCluster) restartNode(id string) {
	c.t.Helper()
	n := c.byID[id]
	if n == nil {
		c.t.Fatalf("unknown node %s", id)
	}
	if n.isRunning() {
		c.stopNode(id)
	}
	c.startNode(n)
}

func (c *testCluster) closeAll() {
	for _, n := range c.nodes {
		c.stopNode(n.id)
	}
}

func (c *testCluster) waitFor(desc string, timeout time.Duration, fn func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for %s after %s", desc, timeout)
}

func (c *testCluster) waitForLeader(exclude ...string) *clusterNode {
	c.t.Helper()
	return c.waitForLeaderWithTermAbove(0, exclude...)
}

func (c *testCluster) waitForLeaderWithTermAbove(minTerm uint64, exclude ...string) *clusterNode {
	c.t.Helper()
	excluded := make(map[string]bool, len(exclude))
	for _, id := range exclude {
		excluded[id] = true
	}

	var found *clusterNode
	c.waitFor("leader election", clusterWaitTimeout, func() bool {
		var leaders []*clusterNode
		for _, n := range c.nodes {
			if excluded[n.id] {
				continue
			}
			_, rn, running := n.getServices()
			if !running || rn == nil {
				continue
			}
			st := rn.Status()
			if st.Role == raft.Leader && st.Writable && st.Term > minTerm {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) == 1 {
			found = leaders[0]
			return true
		}
		return false
	})
	return found
}

func readHardState(t *testing.T, path string) raft.HardState {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read raft state %s: %v", path, err)
	}
	var hs raft.HardState
	if err := json.Unmarshal(raw, &hs); err != nil {
		t.Fatalf("decode raft state %s: %v", path, err)
	}
	return hs
}

func (c *testCluster) activeNodes(nodes []*clusterNode) []*clusterNode {
	if len(nodes) > 0 {
		return nodes
	}
	var out []*clusterNode
	for _, n := range c.nodes {
		if n.isRunning() {
			out = append(out, n)
		}
	}
	return out
}

func (c *testCluster) waitForConvergence(nodes ...*clusterNode) {
	c.t.Helper()
	targets := c.activeNodes(nodes)
	if len(targets) == 0 {
		c.t.Fatal("waitForConvergence called with no target nodes")
	}

	c.waitFor("cluster convergence", clusterWaitTimeout, func() bool {
		var refStatus raft.Status
		var refData map[string]string
		var refLog []raft.Entry

		for i, n := range targets {
			kv, rn, running := n.getServices()
			if !running || kv == nil || rn == nil {
				return false
			}
			st := rn.Status()
			if st.AppliedIndex != st.CommitIndex || st.CommitIndex != st.LastIndex {
				return false
			}
			if kv.LastIdx() != st.AppliedIndex || kv.LastTerm() != st.AppliedTerm {
				return false
			}
			data := kv.List()
			raw, err := os.ReadFile(n.raftPath)
			if err != nil {
				return false
			}
			var hs raft.HardState
			if err := json.Unmarshal(raw, &hs); err != nil {
				return false
			}
			if hs.CommitIndex != st.CommitIndex || uint64(len(hs.Log)) != st.LastIndex {
				return false
			}

			if i == 0 {
				refStatus = st
				refData = data
				refLog = hs.Log
				continue
			}

			if st.AppliedIndex != refStatus.AppliedIndex ||
				st.AppliedTerm != refStatus.AppliedTerm ||
				st.CommitIndex != refStatus.CommitIndex ||
				st.LastIndex != refStatus.LastIndex {
				return false
			}
			if !maps.Equal(data, refData) {
				return false
			}
			if !slices.Equal(hs.Log, refLog) {
				return false
			}
		}
		return true
	})
}

func (c *testCluster) assertConverged(nodes ...*clusterNode) (map[string]string, raft.Status, raft.HardState) {
	c.t.Helper()
	targets := c.activeNodes(nodes)
	if len(targets) == 0 {
		c.t.Fatal("assertConverged called with no target nodes")
	}

	var refData map[string]string
	var refStatus raft.Status
	var refHS raft.HardState

	for i, n := range targets {
		kv, rn, running := n.getServices()
		if !running || kv == nil || rn == nil {
			c.t.Fatalf("node %s is not running", n.id)
		}
		st := rn.Status()
		if st.AppliedIndex != st.CommitIndex || st.CommitIndex != st.LastIndex {
			c.t.Fatalf("node %s indices not converged: applied=%d commit=%d last=%d",
				n.id, st.AppliedIndex, st.CommitIndex, st.LastIndex)
		}
		if kv.LastIdx() != st.AppliedIndex || kv.LastTerm() != st.AppliedTerm {
			c.t.Fatalf("node %s kv watermark (%d,%d) != raft applied (%d,%d)",
				n.id, kv.LastIdx(), kv.LastTerm(), st.AppliedIndex, st.AppliedTerm)
		}
		data := kv.List()
		httpData := c.httpList(n)
		if !maps.Equal(httpData, data) {
			c.t.Fatalf("node %s HTTP /list %v != kv.List() %v", n.id, httpData, data)
		}
		hs := readHardState(c.t, n.raftPath)
		if hs.CommitIndex != st.CommitIndex {
			c.t.Fatalf("node %s persisted commit %d != status commit %d", n.id, hs.CommitIndex, st.CommitIndex)
		}
		if uint64(len(hs.Log)) != st.LastIndex {
			c.t.Fatalf("node %s persisted log len %d != status last %d", n.id, len(hs.Log), st.LastIndex)
		}

		if i == 0 {
			refData = data
			refStatus = st
			refHS = hs
			continue
		}

		if st.AppliedIndex != refStatus.AppliedIndex ||
			st.AppliedTerm != refStatus.AppliedTerm ||
			st.CommitIndex != refStatus.CommitIndex ||
			st.LastIndex != refStatus.LastIndex {
			c.t.Fatalf("node %s status mismatch: got (applied=%d/%d commit=%d last=%d) want (applied=%d/%d commit=%d last=%d)",
				n.id, st.AppliedIndex, st.AppliedTerm, st.CommitIndex, st.LastIndex,
				refStatus.AppliedIndex, refStatus.AppliedTerm, refStatus.CommitIndex, refStatus.LastIndex)
		}
		if !maps.Equal(data, refData) {
			c.t.Fatalf("node %s data mismatch: got %v want %v", n.id, data, refData)
		}
		if !slices.Equal(hs.Log, refHS.Log) {
			c.t.Fatalf("node %s persisted log mismatch:\ngot:  %+v\nwant: %+v", n.id, hs.Log, refHS.Log)
		}
	}
	return refData, refStatus, refHS
}

func (c *testCluster) httpDoJSON(ctx context.Context, method, url string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	return resp.StatusCode, raw, err
}

func (c *testCluster) httpSet(n *clusterNode, key, val string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	status, raw, err := c.httpDoJSON(ctx, http.MethodPost, "http://"+n.id+"/set", map[string]string{"key": key, "val": val})
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("POST /set %s=%q on %s: status=%d err=%v body=%s", key, val, n.id, status, err, string(raw))
	}
}

func (c *testCluster) httpDel(n *clusterNode, key string) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	status, raw, err := c.httpDoJSON(ctx, http.MethodPost, "http://"+n.id+"/del", map[string]string{"key": key})
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("POST /del %s on %s: status=%d err=%v body=%s", key, n.id, status, err, string(raw))
	}
}

func (c *testCluster) httpGet(n *clusterNode, key string) (string, bool) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+n.id+"/get?key="+key, nil)
	if err != nil {
		c.t.Fatalf("new GET request: %v", err)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("GET /get?key=%s on %s: %v", key, n.id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "", false
	}
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		c.t.Fatalf("GET /get?key=%s on %s: status=%d body=%s", key, n.id, resp.StatusCode, string(raw))
	}
	var out struct {
		Key string `json:"key"`
		Val string `json:"val"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		c.t.Fatalf("decode GET response: %v", err)
	}
	return out.Val, true
}

func (c *testCluster) httpList(n *clusterNode) map[string]string {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	status, raw, err := c.httpDoJSON(ctx, http.MethodGet, "http://"+n.id+"/list", nil)
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("GET /list on %s: status=%d err=%v body=%s", n.id, status, err, string(raw))
	}
	var out map[string]string
	if err := json.Unmarshal(raw, &out); err != nil {
		c.t.Fatalf("decode /list on %s: %v", n.id, err)
	}
	return out
}

func (c *testCluster) httpRaftStatus(n *clusterNode) raftStatusResp {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	status, raw, err := c.httpDoJSON(ctx, http.MethodGet, "http://"+n.id+"/raft/status", nil)
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("GET /raft/status on %s: status=%d err=%v body=%s", n.id, status, err, string(raw))
	}
	var out raftStatusResp
	if err := json.Unmarshal(raw, &out); err != nil {
		c.t.Fatalf("decode /raft/status on %s: %v", n.id, err)
	}
	return out
}

func (c *testCluster) httpSnapshot(n *clusterNode) {
	c.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	status, raw, err := c.httpDoJSON(ctx, http.MethodPost, "http://"+n.id+"/snapshot", nil)
	if err != nil || status != http.StatusOK {
		c.t.Fatalf("POST /snapshot on %s: status=%d err=%v body=%s", n.id, status, err, string(raw))
	}
}

func TestClusterSingleNodeElectionAndLifecycle(t *testing.T) {
	c := newTestCluster(t, 1)
	c.startAll()

	leader := c.waitForLeader()
	c.waitForConvergence()

	c.httpSet(leader, "alpha", "1")
	c.httpSet(leader, "beta", "2")
	c.httpSet(leader, "empty", "")
	c.httpDel(leader, "beta")

	c.waitForConvergence()
	data, st, hs := c.assertConverged()

	if val, ok := c.httpGet(leader, "alpha"); !ok || val != "1" {
		t.Fatalf("GET alpha = (%q, %v), want (\"1\", true)", val, ok)
	}
	if val, ok := c.httpGet(leader, "empty"); !ok || val != "" {
		t.Fatalf("GET empty = (%q, %v), want (\"\", true)", val, ok)
	}
	if _, ok := c.httpGet(leader, "beta"); ok {
		t.Fatal("GET beta returned found after DEL")
	}

	// Verify /healthz, /readyz, /metrics.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, path := range []string{"/healthz", "/readyz"} {
		code, raw, err := c.httpDoJSON(ctx, http.MethodGet, "http://"+leader.id+path, nil)
		if err != nil || code != http.StatusOK {
			t.Fatalf("GET %s: status=%d err=%v body=%s", path, code, err, string(raw))
		}
	}
	code, raw, err := c.httpDoJSON(ctx, http.MethodGet, "http://"+leader.id+"/metrics", nil)
	if err != nil || code != http.StatusOK {
		t.Fatalf("GET /metrics: status=%d err=%v body=%s", code, err, string(raw))
	}
	var metrics map[string]any
	if err := json.Unmarshal(raw, &metrics); err != nil {
		t.Fatalf("decode /metrics: %v", err)
	}
	kvMetrics, ok := metrics["kv"].(map[string]any)
	if !ok {
		t.Fatalf("/metrics missing kv object: %+v", metrics)
	}
	appliedIdx, ok := kvMetrics["applied_index"].(float64)
	if !ok || uint64(appliedIdx) != st.AppliedIndex {
		t.Fatalf("/metrics kv.applied_index = %v, want %d", kvMetrics["applied_index"], st.AppliedIndex)
	}

	c.httpSnapshot(leader)

	// Restart single node and verify durable recovery.
	c.restartNode(leader.id)
	restarted := c.waitForLeader()
	c.waitForConvergence()
	afterData, afterSt, afterHS := c.assertConverged()

	if !maps.Equal(afterData, data) {
		t.Fatalf("data changed across restart: got %v want %v", afterData, data)
	}
	if afterSt.AppliedIndex < st.AppliedIndex || afterSt.CommitIndex < st.CommitIndex {
		t.Fatalf("indices regressed across restart: before=(%d,%d) after=(%d,%d)",
			st.AppliedIndex, st.CommitIndex, afterSt.AppliedIndex, afterSt.CommitIndex)
	}
	if len(afterHS.Log) < len(hs.Log) || !slices.Equal(afterHS.Log[:len(hs.Log)], hs.Log) {
		t.Fatalf("persisted log prefix changed across restart")
	}
	if val, ok := c.httpGet(restarted, "alpha"); !ok || val != "1" {
		t.Fatalf("post-restart GET alpha = (%q, %v), want (\"1\", true)", val, ok)
	}
}

func TestClusterThreeNodeReplicationAndConcurrentWrites(t *testing.T) {
	c := newTestCluster(t, 3)
	c.startAll()

	leader := c.waitForLeader()
	c.waitForConvergence()

	var followers []*clusterNode
	for _, n := range c.nodes {
		if n.id != leader.id {
			followers = append(followers, n)
		}
	}

	// Write to follower must be rejected with 403 not leader.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	code, raw, err := c.httpDoJSON(ctx, http.MethodPost, "http://"+followers[0].id+"/set", map[string]string{"key": "nope", "val": "v"})
	if err != nil || code != http.StatusForbidden {
		t.Fatalf("follower POST /set status=%d err=%v body=%s, want 403", code, err, string(raw))
	}

	// Sequential SET / overwrite / empty / DEL.
	c.httpSet(leader, "k1", "v1")
	c.httpSet(leader, "k1", "v1-updated")
	c.httpSet(leader, "k2", "v2")
	c.httpSet(leader, "empty", "")
	c.httpDel(leader, "k2")

	c.waitForConvergence()
	c.assertConverged()

	// Verify follower local reads directly.
	for _, f := range followers {
		if v, ok := c.httpGet(f, "k1"); !ok || v != "v1-updated" {
			t.Fatalf("follower %s GET k1 = (%q, %v), want (\"v1-updated\", true)", f.id, v, ok)
		}
		if v, ok := c.httpGet(f, "empty"); !ok || v != "" {
			t.Fatalf("follower %s GET empty = (%q, %v), want (\"\", true)", f.id, v, ok)
		}
		if _, ok := c.httpGet(f, "k2"); ok {
			t.Fatalf("follower %s GET k2 returned found after DEL", f.id)
		}
	}

	// Concurrent client writes (SET + DEL).
	const workers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("conc-%02d", i)
			val := fmt.Sprintf("val-%02d", i)
			wCtx, wCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer wCancel()
			status, body, reqErr := c.httpDoJSON(wCtx, http.MethodPost, "http://"+leader.id+"/set", map[string]string{"key": key, "val": val})
			if reqErr != nil || status != http.StatusOK {
				errCh <- fmt.Errorf("concurrent SET %s: status=%d err=%v body=%s", key, status, reqErr, string(body))
				return
			}
			if i%3 == 0 {
				status, body, reqErr = c.httpDoJSON(wCtx, http.MethodPost, "http://"+leader.id+"/del", map[string]string{"key": key})
				if reqErr != nil || status != http.StatusOK {
					errCh <- fmt.Errorf("concurrent DEL %s: status=%d err=%v body=%s", key, status, reqErr, string(body))
				}
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for reqErr := range errCh {
		t.Fatal(reqErr)
	}

	c.waitForConvergence()
	data, _, _ := c.assertConverged()

	expected := map[string]string{
		"k1":    "v1-updated",
		"empty": "",
	}
	for i := range workers {
		if i%3 != 0 {
			expected[fmt.Sprintf("conc-%02d", i)] = fmt.Sprintf("val-%02d", i)
		}
	}
	if !maps.Equal(data, expected) {
		t.Fatalf("converged data mismatch:\ngot:  %v\nwant: %v", data, expected)
	}
}

func TestClusterLeaderFailureAndReplacement(t *testing.T) {
	c := newTestCluster(t, 3)
	c.startAll()

	oldLeader := c.waitForLeader()
	c.httpSet(oldLeader, "phase", "one")
	c.httpSet(oldLeader, "keep", "yes")
	c.waitForConvergence()
	oldTerm := c.httpRaftStatus(oldLeader).Term

	// Stop old leader and confirm replacement election.
	c.stopNode(oldLeader.id)
	newLeader := c.waitForLeaderWithTermAbove(oldTerm, oldLeader.id)
	if newLeader.id == oldLeader.id {
		t.Fatalf("replacement leader must differ from stopped leader %s", oldLeader.id)
	}

	// Write while old leader is offline.
	c.httpSet(newLeader, "phase", "two")
	c.httpSet(newLeader, "after-failover", "ok")
	c.httpDel(newLeader, "keep")

	// Restart old leader; it must rejoin and converge.
	c.restartNode(oldLeader.id)
	c.waitForConvergence()
	data, st, _ := c.assertConverged()

	if st.Term <= oldTerm {
		t.Fatalf("expected term > %d after failover, got %d", oldTerm, st.Term)
	}
	expected := map[string]string{
		"phase":          "two",
		"after-failover": "ok",
	}
	if !maps.Equal(data, expected) {
		t.Fatalf("data after failover+rejoin mismatch: got %v want %v", data, expected)
	}
}

func TestClusterFollowerFailureLagCatchupAndRepeatedTransitions(t *testing.T) {
	c := newTestCluster(t, 3)
	c.startAll()

	leader := c.waitForLeader()
	c.httpSet(leader, "init", "v0")
	c.waitForConvergence()

	var follower *clusterNode
	for _, n := range c.nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	// Stop follower and advance leader by multiple entries.
	c.stopNode(follower.id)
	for i := range 15 {
		c.httpSet(leader, fmt.Sprintf("lag-%02d", i), fmt.Sprintf("v-%02d", i))
	}
	c.httpDel(leader, "lag-00")
	c.httpDel(leader, "lag-05")

	// Restart lagging follower and confirm full catchup.
	c.restartNode(follower.id)
	c.waitForConvergence()
	c.assertConverged()

	// Perform repeated leader transitions across the cluster.
	expected := map[string]string{"init": "v0"}
	for i := range 15 {
		if i != 0 && i != 5 {
			expected[fmt.Sprintf("lag-%02d", i)] = fmt.Sprintf("v-%02d", i)
		}
	}

	for round := range 3 {
		curLeader := c.waitForLeader()
		curTerm := c.httpRaftStatus(curLeader).Term
		c.stopNode(curLeader.id)

		nextLeader := c.waitForLeaderWithTermAbove(curTerm, curLeader.id)
		key := fmt.Sprintf("round-%d", round)
		val := fmt.Sprintf("term-%d", c.httpRaftStatus(nextLeader).Term)
		c.httpSet(nextLeader, key, val)
		expected[key] = val

		c.restartNode(curLeader.id)
		c.waitForConvergence()
		data, _, _ := c.assertConverged()
		if !maps.Equal(data, expected) {
			t.Fatalf("round %d data mismatch: got %v want %v", round, data, expected)
		}
	}
}

func TestClusterWholeClusterCloseAndRestart(t *testing.T) {
	c := newTestCluster(t, 3)
	c.startAll()

	leader := c.waitForLeader()
	c.httpSet(leader, "a", "1")
	c.httpSet(leader, "b", "2")
	c.httpSet(leader, "c", "3")
	c.httpDel(leader, "b")
	c.httpSnapshot(leader)
	c.waitForConvergence()

	beforeData, beforeSt, beforeHS := c.assertConverged()

	// Shut down every node cleanly.
	for _, n := range c.nodes {
		c.stopNode(n.id)
	}

	// Restart every node from persisted bbolt + Raft files.
	c.startAll()
	newLeader := c.waitForLeader()
	c.waitForConvergence()
	afterData, afterSt, afterHS := c.assertConverged()

	if !maps.Equal(afterData, beforeData) {
		t.Fatalf("data changed after full restart: got %v want %v", afterData, beforeData)
	}
	if afterSt.AppliedIndex < beforeSt.AppliedIndex || afterSt.CommitIndex < beforeSt.CommitIndex {
		t.Fatalf("indices regressed after full restart: before=(%d,%d) after=(%d,%d)",
			beforeSt.AppliedIndex, beforeSt.CommitIndex, afterSt.AppliedIndex, afterSt.CommitIndex)
	}
	if len(afterHS.Log) < len(beforeHS.Log) || !slices.Equal(afterHS.Log[:len(beforeHS.Log)], beforeHS.Log) {
		t.Fatalf("persisted log prefix mismatch after full restart")
	}

	// Subsequent writes replicate cleanly.
	c.httpSet(newLeader, "post-restart", "yes")
	c.waitForConvergence()
	finalData, _, _ := c.assertConverged()
	if finalData["post-restart"] != "yes" || finalData["a"] != "1" || finalData["c"] != "3" {
		t.Fatalf("unexpected final data: %v", finalData)
	}
}

func TestClusterPartitionLossOfMajorityAndConflictReconciliation(t *testing.T) {
	c := newTestCluster(t, 3)
	c.startAll()

	oldLeader := c.waitForLeader()
	c.httpSet(oldLeader, "base", "ok")
	c.waitForConvergence()
	baseStatus := c.httpRaftStatus(oldLeader)

	var majority []*clusterNode
	var majorityIDs []string
	for _, n := range c.nodes {
		if n.id != oldLeader.id {
			majority = append(majority, n)
			majorityIDs = append(majorityIDs, n.id)
		}
	}

	// Partition {oldLeader} from {majority}.
	c.gate.partition([]string{oldLeader.id}, majorityIDs)

	// Write to isolated leader must fail (no majority) and leaves an uncommitted local entry.
	ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
	code, _, err := c.httpDoJSON(ctx, http.MethodPost, "http://"+oldLeader.id+"/set", map[string]string{
		"key": "uncommitted",
		"val": "stale-leader",
	})
	cancel()
	if err == nil && code == http.StatusOK {
		t.Fatal("isolated minority leader must not commit writes")
	}

	// Confirm the minority leader actually persisted an uncommitted conflicting entry.
	c.waitFor("minority uncommitted entry persisted", 2*time.Second, func() bool {
		hs := readHardState(t, oldLeader.raftPath)
		return uint64(len(hs.Log)) > hs.CommitIndex && hs.CommitIndex == baseStatus.CommitIndex
	})
	staleHS := readHardState(t, oldLeader.raftPath)
	lastStale := staleHS.Log[len(staleHS.Log)-1]
	if lastStale.Key != "uncommitted" || lastStale.Term != baseStatus.Term {
		t.Fatalf("expected uncommitted entry for key=uncommitted term=%d, got %+v", baseStatus.Term, lastStale)
	}

	// Majority side elects a new leader and commits new entries.
	newLeader := c.waitForLeaderWithTermAbove(baseStatus.Term, oldLeader.id)
	c.httpSet(newLeader, "committed-by-majority", "winner")
	c.httpSet(newLeader, "base", "updated")
	c.waitForConvergence(majority...)

	// Heal partition; isolated old leader must truncate uncommitted conflict and converge.
	c.gate.heal()
	c.waitForConvergence()
	data, st, hs := c.assertConverged()

	if st.Term <= baseStatus.Term {
		t.Fatalf("expected healed cluster term > %d, got %d", baseStatus.Term, st.Term)
	}
	if _, exists := data["uncommitted"]; exists {
		t.Fatalf("uncommitted key survived partition heal: %v", data)
	}
	for _, entry := range hs.Log {
		if entry.Key == "uncommitted" {
			t.Fatalf("uncommitted entry survived in persisted log: %+v", hs.Log)
		}
	}
	expected := map[string]string{
		"base":                  "updated",
		"committed-by-majority": "winner",
	}
	if !maps.Equal(data, expected) {
		t.Fatalf("healed cluster data mismatch: got %v want %v", data, expected)
	}
}

func TestClusterCommittedUnappliedRecoveryExcludesUncommitted(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "node-0")
	dbPath := base + ".db"
	raftPath := base + ".raft"

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	id := ln.Addr().String()
	m, err := raft.NewMembership(id, nil)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("NewMembership: %v", err)
	}

	// Persist entry 1 in the KV DB, leaving committed entries 2-3 unapplied and entry 4 uncommitted.
	kv, err := NewKV(dbPath)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("NewKV: %v", err)
	}
	if err := kv.ApplyRaft(string(raft.OpSet), 1, 1, "committed1", "v1"); err != nil {
		_ = kv.Close()
		_ = ln.Close()
		t.Fatalf("ApplyRaft entry 1: %v", err)
	}
	if err := kv.Close(); err != nil {
		_ = ln.Close()
		t.Fatalf("kv.Close: %v", err)
	}

	hs := raft.HardState{
		NodeID:      m.ID,
		ClusterID:   m.ClusterID,
		CurrentTerm: 2,
		CommitIndex: 3,
		Log: []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "committed1", Val: "v1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: "committed2", Val: "v2"},
			{Idx: 3, Term: 2, Op: raft.OpSet, Key: "committed3", Val: "v3"},
			{Idx: 4, Term: 2, Op: raft.OpSet, Key: "uncommitted", Val: "must-not-apply"},
		},
	}
	raw, err := json.Marshal(hs)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("marshal HardState: %v", err)
	}
	if err := os.WriteFile(raftPath, raw, 0600); err != nil {
		_ = ln.Close()
		t.Fatalf("write raft state: %v", err)
	}

	// Reopen KV + Raft node WITHOUT starting Raft ticks; recovery alone must replay 2..3 and exclude 4.
	kv2, err := NewKV(dbPath)
	if err != nil {
		_ = ln.Close()
		t.Fatalf("reopen NewKV: %v", err)
	}
	cfg := raft.Config{
		ID:        m.ID,
		ClusterID: m.ClusterID,
		Peers:     m.Peers,
		StatePath: raftPath,
	}
	rn, err := raft.OpenNode(cfg, kv2, raft.NewHTTPTransport(raft.DefaultRequestTimeout))
	if err != nil {
		_ = kv2.Close()
		_ = ln.Close()
		t.Fatalf("raft.OpenNode: %v", err)
	}
	srv := &http.Server{
		Addr:              id,
		Handler:           NewRouter(kv2, rn),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		rn.Drain()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(ctx)
		cancel()
		rn.Close()
		_ = kv2.Close()
	})

	st := rn.Status()
	if st.AppliedIndex != 3 || st.AppliedTerm != 2 || st.CommitIndex != 3 || st.LastIndex != 4 {
		t.Fatalf("unexpected recovered status: %+v", st)
	}
	if kv2.LastIdx() != 3 || kv2.LastTerm() != 2 {
		t.Fatalf("unexpected recovered KV watermark: (%d,%d)", kv2.LastIdx(), kv2.LastTerm())
	}

	expected := map[string]string{
		"committed1": "v1",
		"committed2": "v2",
		"committed3": "v3",
	}
	if got := kv2.List(); !maps.Equal(got, expected) {
		t.Fatalf("recovered kv.List() = %v, want %v", got, expected)
	}

	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get("http://" + id + "/get?key=uncommitted")
	if err != nil {
		t.Fatalf("GET uncommitted: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET uncommitted status = %d, want 404", resp.StatusCode)
	}

	resp, err = client.Get("http://" + id + "/list")
	if err != nil {
		t.Fatalf("GET /list: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /list status = %d, body=%s", resp.StatusCode, string(body))
	}
	var listed map[string]string
	if err := json.Unmarshal(body, &listed); err != nil {
		t.Fatalf("decode /list: %v", err)
	}
	if !maps.Equal(listed, expected) {
		t.Fatalf("recovered HTTP /list = %v, want %v", listed, expected)
	}
}
