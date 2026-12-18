//go:build legacy

package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func writeCommand(t *testing.T, m *member, op, key, val string) uint64 {
	t.Helper()
	data, _ := json.Marshal(map[string]string{"key": key, "val": val})
	rec := httptest.NewRecorder()
	(*m.handler.Load()).ServeHTTP(rec, httptest.NewRequest("POST", "/"+op, bytes.NewReader(data)))
	var reply struct {
		Idx uint64
		OK  bool
	}
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &reply) != nil || !reply.OK || reply.Idx == 0 || m.kv.LastIdx() < reply.Idx {
		t.Fatalf("%s failed: %d %s %+v", op, rec.Code, rec.Body, m.node.Status())
	}
	return reply.Idx
}

func (c *cluster) converge(index uint64, want map[string]string) {
	c.t.Helper()
	eventually(c.t, func() bool {
		for _, m := range c.members {
			if m.handler.Load() == nil || m.isolated.Load() {
				continue
			}
			s := m.node.Status()
			if s.AppliedIndex != index || s.CommitIndex != index || s.LastIndex != index || s.AppliedTerm != m.kv.LastTerm() || m.kv.LastIdx() != index || !maps.Equal(want, m.kv.List()) {
				return false
			}
		}
		return true
	})
	var log []raft.Entry
	for _, m := range c.members {
		if m.handler.Load() == nil || m.isolated.Load() {
			continue
		}
		raw, err := os.ReadFile(m.path + ".raft")
		if err != nil {
			c.t.Fatal(err)
		}
		var st struct {
			Entries []raft.Entry `json:"entries"`
		}
		if err := json.Unmarshal(raw, &st); err != nil {
			c.t.Fatal(err)
		}
		if log != nil && !slices.Equal(st.Entries, log) {
			c.t.Fatal("Raft logs diverged", m.node.Status())
		}
		log = st.Entries
	}
}

func TestElectionAndWrites(t *testing.T) {
	for _, size := range []int{1, 3, 5, 7} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			c := newCluster(t, size)
			for _, m := range c.members {
				m.node.Run()
			}
			leader := c.leader()
			initial := leader.node.Status()
			c.converge(initial.AppliedIndex, nil)
			for _, m := range c.members {
				records, err := m.kv.wal.ReadAll()
				if err != nil || len(records) == 0 || records[len(records)-1].Op != OpNoop || m.kv.LastTerm() != initial.Term {
					t.Fatal(records, err)
				}
			}
			idx := writeCommand(t, leader, "set", "x", "")
			c.converge(idx, map[string]string{"x": ""})
			idx = writeCommand(t, leader, "del", "x", "")
			c.converge(idx, nil)
			idx = writeCommand(t, leader, "set", "survives", "restart")
			want := map[string]string{"survives": "restart"}
			c.converge(idx, want)
			for _, m := range c.members {
				m.stop(t)
			}
			for _, m := range c.members {
				c.open(m)
			}
			c.converge(idx, want)
			for _, m := range c.members {
				m.node.Run()
			}
			leader = c.leader()
			st := leader.node.Status()
			if st.Term <= initial.Term || st.AppliedIndex <= idx {
				t.Fatal(st)
			}
			c.converge(st.AppliedIndex, want)
			if size == 1 {
				return
			}

			// Leave exactly a majority, then one fewer. Offline voters still count.
			var live []*member
			for _, m := range c.members {
				if m != leader {
					live = append(live, m)
				}
			}
			for _, m := range live[size/2:] {
				m.stop(t)
			}
			idx = writeCommand(t, leader, "set", "majority", "ok")
			want["majority"] = "ok"
			c.converge(idx, want)
			live[0].stop(t)
			rec := httptest.NewRecorder()
			(*leader.handler.Load()).ServeHTTP(rec, httptest.NewRequest("POST", "/del", strings.NewReader(`{"key":"majority"}`)))
			if rec.Code != 503 || leader.node.Status().Writable || leader.kv.LastIdx() != idx || !maps.Equal(want, leader.kv.List()) {
				t.Fatal(rec.Code, leader.node.Status())
			}
		})
	}
}

// The caller disconnects after the leader appends but before the majority
// responds. Returning from ServeHTTP must not abandon the proposal.
func disconnect(t *testing.T, leader *member, key string) uint64 {
	t.Helper()
	idx := leader.node.Status().LastIndex + 1
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/set", strings.NewReader(fmt.Sprintf(`{"key":%q,"val":"pending"}`, key)))
	done := make(chan struct{})
	rec := httptest.NewRecorder()
	go func() { (*leader.handler.Load()).ServeHTTP(rec, req); close(done) }()
	eventually(t, func() bool { return leader.node.Status().LastIndex == idx })
	cancel()
	select {
	case <-done:
	case <-time.After(350 * time.Millisecond):
		t.Fatal("waiter did not cancel")
	}
	if rec.Body.Len() != 0 {
		t.Fatal("wrote response after disconnect", rec.Body)
	}
	return idx
}

func TestClientDisconnect(t *testing.T) {
	c := newCluster(t, 3)
	a := c.members[0]
	a.node.Run()
	c.leader()
	for _, m := range c.members[1:] {
		m.delay.Store(int64(2 * time.Second))
	}
	idx := disconnect(t, a, "x")
	if a.kv.LastIdx() >= idx {
		t.Fatal("applied before quorum")
	}
	for _, m := range c.members[1:] {
		m.delay.Store(0)
	}
	c.converge(idx, map[string]string{"x": "pending"})
}

func TestFailoverNOOPCommitsPriorTerm(t *testing.T) {
	c := newCluster(t, 5)
	a, b := c.members[0], c.members[1]
	a.node.Run()
	c.leader()
	idx := writeCommand(t, a, "set", "confirmed", "ok")
	c.converge(idx, map[string]string{"confirmed": "ok"})
	for _, m := range c.members[2:] {
		m.isolated.Store(true)
	}
	pending := disconnect(t, a, "x")
	eventually(t, func() bool { return b.node.Status().LastIndex == pending })
	old := a.node.Status().Term
	for _, m := range c.members[:2] {
		if m.kv.LastIdx() != idx || m.node.Status().CommitIndex != idx {
			t.Fatal("minority committed", m.node.Status())
		}
	}
	a.stop(t)
	for _, m := range c.members[2:] {
		m.isolated.Store(false)
	}
	b.node.Run()
	if c.leader() != b {
		t.Fatal("unexpected leader")
	}
	want := map[string]string{"confirmed": "ok", "x": "pending"}
	c.converge(pending+1, want)
	c.open(a)
	c.converge(pending+1, want)
	for _, m := range c.members {
		entries, err := m.kv.wal.ReadAll()
		if err != nil || len(entries) != int(pending+1) || entries[pending-1].Term != old || entries[pending].Op != OpNoop || entries[pending].Term <= old {
			t.Fatal(entries, err)
		}
	}
}

func TestPartitionRepair(t *testing.T) {
	c := newCluster(t, 3)
	old := c.members[0]
	old.node.Run()
	c.leader()
	idx := writeCommand(t, old, "set", "first", "ok")
	c.converge(idx, map[string]string{"first": "ok"})
	old.isolated.Store(true)
	disconnect(t, old, "discard")
	for _, m := range c.members[1:] {
		m.node.Run()
	}
	leader := c.leader()
	idx = writeCommand(t, leader, "set", "new", "ok")
	old.isolated.Store(false)
	c.converge(idx, map[string]string{"first": "ok", "new": "ok"})
	if st := old.node.Status(); st.Role == raft.Leader || st.Term != leader.node.Status().Term {
		t.Fatal(st)
	}
}

func TestIdleLeaderRepairsFollower(t *testing.T) {
	c := newCluster(t, 3)
	a, offline := c.members[0], c.members[2]
	offline.isolated.Store(true)
	a.node.Run()
	c.leader()
	var idx uint64
	for i := range 70 {
		idx = writeCommand(t, a, "set", "k", fmt.Sprint(i))
	}
	offline.isolated.Store(false)
	c.converge(idx, map[string]string{"k": "69"})
}

func TestSnapshotUnderLoad(t *testing.T) {
	c := newCluster(t, 3)
	for _, m := range c.members {
		m.node.Run()
	}
	a := c.leader()
	term := a.node.Status().Term
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 6 {
		wg.Go(func() {
			<-start
			for j := range 12 {
				key := fmt.Sprintf("k-%d-%d", i, j)
				if _, err := a.node.Submit(t.Context(), raft.Entry{Op: raft.OpSet, Key: key, Val: "ok"}); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Go(func() {
		<-start
		for range 16 {
			if err := a.kv.Snapshot(); err != nil {
				t.Error(err)
				return
			}
			for _, path := range []string{"/healthz", "/readyz", "/raft/status", "/metrics"} {
				r := httptest.NewRecorder()
				(*a.handler.Load()).ServeHTTP(r, httptest.NewRequest(http.MethodGet, path, nil))
				if r.Code != 200 {
					t.Error(path, r.Code)
				}
			}
		}
	})
	close(start)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("deadlock")
	}
	data, idx := a.kv.List(), a.kv.LastIdx()
	if len(data) != 72 || a.node.Status().Term != term {
		t.Fatal(len(data), a.node.Status())
	}
	c.converge(idx, data)
	for _, m := range c.members {
		m.stop(t)
	}
	for _, m := range c.members {
		c.open(m)
	}
	c.converge(idx, data)
}

func TestMinorityElection(t *testing.T) {
	for _, size := range []int{3, 5, 7} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			c := newCluster(t, size)
			for _, m := range c.members[size/2:] {
				m.isolated.Store(true)
			}
			first := c.members[0]
			first.node.Run()
			// Observe a retry. One full election has elapsed without a majority.
			eventually(t, func() bool { return first.node.Status().Term >= 2 })
			if st := first.node.Status(); st.Role == raft.Leader || st.LastIndex != 0 || st.Writable {
				t.Fatal(st)
			}
			c.members[size/2].isolated.Store(false)
			if leader := c.leader(); leader != first {
				t.Fatal("majority failed to elect")
			}
			c.converge(1, nil)
		})
	}
}

func TestSlowMinority(t *testing.T) {
	c := newCluster(t, 5)
	a := c.members[0]
	a.node.Run()
	c.leader()
	term := a.node.Status().Term
	for _, m := range c.members[3:] {
		m.delay.Store(int64(4 * time.Second))
	}
	// The two responsive followers campaign if their heartbeats stop.
	for _, m := range c.members[1:3] {
		m.node.Run()
	}
	var idx uint64
	for i := range 10 {
		idx = writeCommand(t, a, "set", "a", fmt.Sprint(i))
	}
	for _, m := range c.members[3:] {
		m.delay.Store(0)
	}
	c.converge(idx, map[string]string{"a": "9"})
	if a.node.Status().Term != term {
		t.Fatal("lost leadership with responsive majority")
	}
}

func TestClientDisconnectDuringApply(t *testing.T) {
	c := newCluster(t, 1)
	a := c.members[0]
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	a.kv.beforeMutation = func() error {
		if a.node.Status().CommitIndex == 2 {
			close(entered)
			<-release
		}
		return nil
	}
	a.node.Run()
	c.leader()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/set", strings.NewReader(`{"key":"x","val":"pending"}`))
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { (*a.handler.Load()).ServeHTTP(rec, req); close(done) }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("apply did not begin")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(350 * time.Millisecond):
		t.Fatal("handler blocked on apply")
	}
	if rec.Body.Len() != 0 || a.node.Status().AppliedIndex != 1 {
		t.Fatal("premature reply or application")
	}
	unblock()
	c.converge(2, map[string]string{"x": "pending"})
}

// TestThreeNodeFailover exercises the public write path on both sides of a leader stop.
func TestThreeNodeFailover(t *testing.T) {
	c := newCluster(t, 3)
	for _, m := range c.members {
		m.node.Run()
	}
	first := c.leader()
	firstTerm := first.node.Status().Term
	index := writeCommand(t, first, "set", "1", "2")
	c.converge(index, map[string]string{"1": "2"})

	first.stop(t)
	second := c.leader()
	if second == first || second.node.Status().Term <= firstTerm {
		t.Fatalf("expected a replacement leader in a higher term, got %+v", second.node.Status())
	}
	next := writeCommand(t, second, "set", "3", "4")
	if next <= index {
		t.Fatalf("write index did not advance: %d -> %d", index, next)
	}
	want := map[string]string{"1": "2", "3": "4"}
	c.converge(next, want)

	c.open(first)
	first.node.Run()
	c.converge(next, want)
}
