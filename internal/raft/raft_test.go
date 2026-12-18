package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type recordingStore struct {
	mu      sync.Mutex
	data    map[string]string
	entries []Entry
	before  func(Entry) error
}

func (s *recordingStore) ApplyRaft(op string, idx, term uint64, key, val string) error {
	e := Entry{Idx: idx, Term: term, Op: OpType(op), Key: key, Val: val}
	if s.before != nil {
		if err := s.before(e); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if idx != uint64(len(s.entries))+1 {
		return errors.New("application out of order")
	}
	s.entries = append(s.entries, e)
	s.data = StateAt(s.entries)
	return nil
}
func (s *recordingStore) LastIdx() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return uint64(len(s.entries))
}
func (s *recordingStore) LastTerm() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.entries) == 0 {
		return 0
	}
	return s.entries[len(s.entries)-1].Term
}
func (s *recordingStore) List() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.data)
}

type fakeRPC struct {
	vote   func(context.Context, string, VoteArgs) (VoteReply, error)
	append func(context.Context, string, AppendArgs) (AppendReply, error)
}

func (f fakeRPC) RequestVote(ctx context.Context, id string, a VoteArgs) (VoteReply, error) {
	if f.vote != nil {
		return f.vote(ctx, id, a)
	}
	return VoteReply{VoterID: id, ClusterID: a.ClusterID, Term: a.Term, VoteGranted: true}, nil
}
func (f fakeRPC) AppendEntries(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
	if f.append != nil {
		return f.append(ctx, id, a)
	}
	return ack(id, a), nil
}
func ack(id string, a AppendArgs) AppendReply {
	return AppendReply{VoterID: id, ClusterID: a.ClusterID, Term: a.Term, Success: true}
}

func await(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("condition timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

var peers = []string{"a:1", "b:2"}

func openTest(t *testing.T, path string, s *recordingStore, tr NodeTransport, others ...string) *Node {
	t.Helper()
	n, err := OpenNode(t.Context(), "n:3", others, s, tr, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	n.ElectionMinTime = time.Hour
	n.ElectionMaxTime = time.Hour
	n.HeartbeatInterval = 10 * time.Millisecond
	return n
}

// campaign advances the test election to the scheduled deadline without sleeping.
func campaign(n *Node) {
	n.mu.Lock()
	deadline := n.deadline
	n.mu.Unlock()
	n.startElection(deadline)
}

func start(t *testing.T, n *Node) {
	t.Helper()
	n.Run()
	campaign(n)
	await(t, func() bool { return n.Status().Writable })
}

func TestMembership(t *testing.T) {
	for _, size := range []int{1, 3, 5, 7, 9, 101, 1001} {
		var ids []string
		for i := 1; i < size; i++ {
			ids = append(ids, fmt.Sprintf("node:%d", i))
		}
		m, err := NewMembership("self:1", ids)
		if err != nil || m.quorum() != size/2+1 {
			t.Fatal(size, m.quorum(), err)
		}
	}
	for _, bad := range []string{"a:1", "a:1,b:2,c:3", "a:1,b:2,c:3,d:4,e:5", "a:1,,", "a:1,a:1", "n:3,a:1", "a:1, ", "a:1,missing", "a:1,0.0.0.0:12", "a:1,host:0", "a:1,foo:65536", "a:1,http://foo:80", "a:1,-hi:123", "a:1,foo:01", "a:1,[::]:4"} {
		if _, err := ParseMembership("n:3", bad); err == nil {
			t.Error("accepted", bad)
		}
	}
	path := filepath.Join(t.TempDir(), "raft")
	n := openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	for _, test := range []struct{ id, cluster string }{{"x:8", n.membership.ClusterID}, {"a:1", "different"}, {"n:3", n.membership.ClusterID}} {
		if _, err := n.RequestVote(t.Context(), VoteArgs{Term: 99, CandidateID: test.id, ClusterID: test.cluster}); err == nil {
			t.Fatal("invalid vote accepted")
		}
		if _, err := n.AppendEntries(t.Context(), AppendArgs{Term: 99, LeaderID: test.id, ClusterID: test.cluster}); err == nil || n.Status().Term != 0 {
			t.Fatal("invalid append changed term")
		}
	}
	n.Close()
	openTest(t, path, &recordingStore{}, fakeRPC{}, "b:2", "a:1").Close()
	for _, other := range [][]string{nil, {"a:1", "c:3"}, {"a:1", "b:2", "c:3", "d:4"}} {
		if n, err := OpenNode(t.Context(), "n:3", other, &recordingStore{}, fakeRPC{}, path); err == nil {
			n.Close()
			t.Fatal("accepted changed membership")
		}
	}
}

func TestSingleNodeElection(t *testing.T) {
	s := &recordingStore{}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), s, nil)
	start(t, n)
	for i, e := range []Entry{{Op: OpSet, Key: "k", Val: "v"}, {Op: OpDel, Key: "k"}} {
		idx, err := n.Submit(t.Context(), e)
		if err != nil || idx != uint64(i+2) {
			t.Fatal(idx, err)
		}
	}
	n.Close()
	if !slices.Equal(s.entries, []Entry{{Idx: 1, Term: 1, Op: OpNoop}, {Idx: 2, Term: 1, Op: OpSet, Key: "k", Val: "v"}, {Idx: 3, Term: 1, Op: OpDel, Key: "k"}}) {
		t.Fatal(s.entries)
	}
	if _, err := n.Submit(t.Context(), Entry{Op: OpDel, Key: "k"}); err == nil {
		t.Fatal("closed node accepted proposals")
	}
}

func TestCloseDrainsRaftRPCs(t *testing.T) {
	for _, kind := range []string{"vote", "heartbeat", "proposal"} {
		t.Run(kind, func(t *testing.T) {
			var inflight atomic.Int32
			block := func(ctx context.Context) error {
				inflight.Add(1)
				defer inflight.Add(-1)
				<-ctx.Done()
				return ctx.Err()
			}
			tr := fakeRPC{
				vote: func(ctx context.Context, id string, a VoteArgs) (VoteReply, error) {
					if kind == "vote" {
						return VoteReply{}, block(ctx)
					}
					return fakeRPC{}.RequestVote(ctx, id, a)
				},
				append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
					if kind == "heartbeat" || len(a.Entries) > 0 && a.Entries[0].Op == OpSet {
						return AppendReply{}, block(ctx)
					}
					return ack(id, a), nil
				},
			}
			n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, tr, peers...)
			n.RequestTimeout = time.Minute
			n.Run()
			campaign(n)
			if kind == "proposal" {
				await(t, func() bool { return n.Status().Writable })
				go n.Submit(t.Context(), Entry{Op: OpSet, Key: "x"})
			}
			await(t, func() bool { return inflight.Load() == 2 })
			done := make(chan struct{})
			go func() { n.Close(); close(done) }()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("Close hung")
			}
			if inflight.Load() != 0 {
				t.Fatal("RPC leaked")
			}
			if len(n.waiters) != 0 {
				t.Fatal("closed node retained client waiters")
			}
		})
	}
}

func TestDuplicateAndStaleReplies(t *testing.T) {
	var replies atomic.Int32
	tr := fakeRPC{vote: func(ctx context.Context, id string, a VoteArgs) (VoteReply, error) {
		r, _ := fakeRPC{}.RequestVote(ctx, id, a)
		switch id {
		case "b:2":
			r.VoterID = "a:1"
		case "c:3":
			r.Term--
		case "d:4":
			r.ClusterID = "wrong"
		}
		replies.Add(1)
		return r, nil
	}}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, tr, "a:1", "b:2", "c:3", "d:4")
	campaign(n)
	await(t, func() bool { return replies.Load() == 4 })
	n.Close()
	if n.Status().LastIndex != 0 {
		t.Fatal("won with one remote vote")
	}
}

func TestPendingProposalSurvivesLostQuorum(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	s := &recordingStore{}
	tr := fakeRPC{append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
		r := ack(id, a)
		if len(a.Entries) > 0 && a.Entries[len(a.Entries)-1].Idx > 1 {
			switch id {
			case "b:2":
				r.VoterID = "a:1"
			case "c:3":
				r.Term--
			case "d:4":
				r.ClusterID = ""
			}
		}
		return r, nil
	}}
	ids := []string{"a:1", "b:2", "c:3", "d:4"}
	n := openTest(t, path, s, tr, ids...)
	start(t, n)
	if _, err := n.Submit(t.Context(), Entry{Op: OpSet, Key: "pending"}); !errors.Is(err, ErrNoQuorum) {
		t.Fatal(err)
	}
	n.Close()
	n = openTest(t, path, s, tr, ids...)
	st := n.Status()
	if st.LastIndex != 2 || st.CommitIndex != 1 || st.AppliedIndex != 1 || len(s.List()) != 0 {
		t.Fatal(st)
	}
}

func (s *recordingStore) ValidateHistory(prefix []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Equal(prefix, s.entries) {
		return errors.New("unexpected recovered prefix")
	}
	return nil
}
