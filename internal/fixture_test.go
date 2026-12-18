package internal

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(6 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("timed out waiting for cluster state")
		}
	}
}

// The listener stays bound across restarts. Each generation opens the same
// files and gets a fresh node, KV and handler.
type member struct {
	id, path string
	server   *httptest.Server
	kv       *KV
	node     *raft.Node
	handler  atomic.Pointer[http.Handler]
	isolated atomic.Bool
	delay    atomic.Int64
}

type cluster struct {
	t       *testing.T
	members []*member
	byID    map[string]*member
}

func newCluster(t *testing.T, size int) *cluster {
	t.Helper()
	c := &cluster{t: t, byID: map[string]*member{}}
	root := t.TempDir()
	for i := range size {
		srv := httptest.NewUnstartedServer(nil)
		m := &member{id: srv.Listener.Addr().String(), path: filepath.Join(root, fmt.Sprint(i), "kv.wal"), server: srv}
		if err := os.Mkdir(filepath.Dir(m.path), 0700); err != nil {
			t.Fatal(err)
		}
		c.members = append(c.members, m)
		c.byID[m.id] = m
		srv.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if h := m.handler.Load(); h != nil {
				(*h).ServeHTTP(w, r)
				return
			}
			w.WriteHeader(503)
		})
		srv.Start()
		t.Cleanup(srv.Close)
	}
	t.Cleanup(func() {
		for _, m := range c.members {
			m.stop(t)
		}
	})
	for _, m := range c.members {
		c.open(m)
	}
	return c
}

func (m *member) stop(t *testing.T) {
	if m.handler.Swap(nil) == nil {
		return
	}
	m.node.Close()
	if err := m.kv.Close(); err != nil {
		t.Error(err)
	}
}

func (c *cluster) open(m *member) {
	c.t.Helper()
	var peers []string
	for _, other := range c.members {
		if m != other {
			peers = append(peers, other.id)
		}
	}
	slices.Sort(peers)
	kv, err := NewKV(m.path)
	if err != nil {
		c.t.Fatal(err)
	}
	tr := &links{from: m, cluster: c, wire: raft.NewHTTPTransport(time.Second)}
	n, err := raft.OpenNode(c.t.Context(), m.id, peers, kv, tr, m.path+".raft")
	if err != nil {
		kv.Close()
		c.t.Fatal(err)
	}
	n.Config.HeartbeatInterval = 25 * time.Millisecond
	n.Config.ElectionMinTime = 180 * time.Millisecond
	n.Config.ElectionMaxTime = 380 * time.Millisecond
	if len(peers) == 0 {
		n.Config.ElectionMinTime, n.Config.ElectionMaxTime = time.Millisecond, 2*time.Millisecond
	}
	m.kv, m.node = kv, n
	h := NewRouter(kv, n)
	m.handler.Store(&h)
}

type links struct {
	from    *member
	cluster *cluster
	wire    raft.NodeTransport
}

func (l *links) connect(ctx context.Context, id string) error {
	to := l.cluster.byID[id]
	if l.from.isolated.Load() || to.isolated.Load() {
		return errors.New("isolated")
	}
	if d := time.Duration(to.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (l *links) RequestVote(ctx context.Context, id string, a raft.RequestArgs) (raft.RequestReply, error) {
	if err := l.connect(ctx, id); err != nil {
		return raft.RequestReply{}, err
	}
	return l.wire.RequestVote(ctx, id, a)
}
func (l *links) AppendEntries(ctx context.Context, id string, a raft.AppendArgs) (raft.AppendReply, error) {
	if err := l.connect(ctx, id); err != nil {
		return raft.AppendReply{}, err
	}
	return l.wire.AppendEntries(ctx, id, a)
}

func (c *cluster) leader() *member {
	c.t.Helper()
	var found *member
	eventually(c.t, func() bool {
		found = nil
		for _, m := range c.members {
			if m.handler.Load() != nil && !m.isolated.Load() && m.node.IsLeader() {
				if found != nil {
					return false
				}
				if !m.node.Status().Writable {
					return false
				}
				found = m
			}
		}
		return found != nil
	})
	return found
}
