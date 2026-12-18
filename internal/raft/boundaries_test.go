package raft

import (
	"context"
	"errors"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRejectSelfAsRemoteLeader(t *testing.T) {
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, nil)
	start(t, n)
	st := n.Status()
	reply, err := n.AppendEntries(t.Context(), AppendArgs{ClusterID: st.ClusterID, LeaderID: st.ID, Term: st.Term, Entries: []Entry{{Op: OpNoop, Term: st.Term}}})
	if err == nil || reply.Success || st.LastIndex != n.Status().LastIndex {
		t.Fatalf("self accepted as RPC sender, index %d -> %d", st.LastIndex, n.Status().LastIndex)
	}
}

func TestStepDownReleasesDisplacedWaiter(t *testing.T) {
	s := &recordingStore{}
	sent, release := make(chan struct{}, len(peers)), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	tr := fakeRPC{append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
		if len(a.Entries) != 0 && a.Entries[0].Op == OpSet {
			sent <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return AppendReply{}, ctx.Err()
			}
		}
		return ack(id, a), nil
	}}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), s, tr, peers...)
	n.RequestTimeout = 5 * time.Second
	cmd := Entry{Op: OpSet, Key: "k", Val: "displaced"}
	if _, err := n.Submit(t.Context(), cmd); !errors.Is(err, ErrNotLeader) {
		t.Fatal("follower accepted a command", err)
	}
	start(t, n)
	done := make(chan error, 1)
	go func() { _, err := n.Submit(t.Context(), cmd); done <- err }()
	await(t, func() bool { return len(sent) == len(peers) })
	a := AppendArgs{
		ClusterID: n.membership.ClusterID, LeaderID: peers[0], Term: 2,
		PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2,
		Entries: []Entry{{Idx: 2, Term: 2, Op: OpSet, Key: "k", Val: "replacement"}},
	}
	if r, err := n.AppendEntries(t.Context(), a); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrNotLeader) {
			t.Fatal("wrong result for displaced command", err)
		}
	case <-time.After(time.Second):
		t.Fatal("client still waiting after step-down")
	}
	unblock()
	await(t, func() bool { return n.Status().AppliedIndex == 2 })
	n.Close()
	if s.List()["k"] != "replacement" || len(n.waiters) != 0 {
		t.Fatal("late reply changed the outcome", s.List(), n.waiters)
	}
}

func TestCancelDuringCommitSync(t *testing.T) {
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	n.storage.beforeSync = func(h HardState) error {
		if h.CommitIndex == 2 {
			close(entered)
			<-release
		}
		return nil
	}
	start(t, n)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { _, err := n.Submit(ctx, Entry{Op: OpSet, Key: "k"}); result <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("commit never started")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("caller remained blocked on commit sync")
	}
	if n.Status().AppliedIndex != 1 {
		t.Fatal("premature application")
	}
	unblock()
	await(t, func() bool { return n.Status().AppliedIndex == 2 })
}

func TestCanceledWritesLeaveNoQueueDuringSync(t *testing.T) {
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	n.storage.beforeSync = func(h HardState) error {
		if h.CommitIndex == 2 {
			close(entered)
			<-release
		}
		return nil
	}
	start(t, n)
	first := make(chan error, 1)
	go func() { _, err := n.Submit(t.Context(), Entry{Op: OpSet, Key: "first"}); first <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("commit never started")
	}
	baseline := runtime.NumGoroutine()
	var callers sync.WaitGroup
	for range 64 {
		callers.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
			defer cancel()
			if _, err := n.Submit(ctx, Entry{Op: OpSet, Key: "abandoned"}); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("waiting for admission returned %v", err)
			}
		})
	}
	callers.Wait()
	// The test owns this node and runs serially. Allow some unrelated runtime activity.
	if retained := runtime.NumGoroutine() - baseline; retained > 8 {
		t.Fatalf("retained %d goroutines for 64 canceled calls while sync was blocked", retained)
	}
	unblock()
	if err := <-first; err != nil || n.Status().LastIndex != 2 {
		t.Fatal("unexpected write after cancellation", err, n.Status())
	}
}

func TestHeartbeatDuringCommitSync(t *testing.T) {
	var calls atomic.Int32
	tr := fakeRPC{append: func(_ context.Context, id string, a AppendArgs) (AppendReply, error) {
		calls.Add(1)
		return ack(id, a), nil
	}}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, tr, peers...)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	n.storage.beforeSync = func(h HardState) error {
		if h.CommitIndex == 2 {
			close(entered)
			<-release
		}
		return nil
	}
	start(t, n)
	done := make(chan error, 1)
	go func() { _, err := n.Submit(t.Context(), Entry{Op: OpSet, Key: "key"}); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("commit never started")
	}
	initial := calls.Load()
	deadline := time.Now().Add(300 * time.Millisecond)
	for calls.Load()-initial < 6 {
		if time.Now().After(deadline) {
			t.Fatalf("peer workers stalled, only %d RPCs during fsync", calls.Load()-initial)
		}
		time.Sleep(time.Millisecond)
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Each peer RPC must fit one transport batch so successful prefixes are
// recorded even when the remaining suffix would exceed the deadline.
func TestRepairAdvancesPerBatch(t *testing.T) {
	var offline atomic.Bool
	offline.Store(true)
	var last atomic.Uint64
	tr := fakeRPC{append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
		if id == peers[0] {
			if offline.Load() {
				return AppendReply{}, errors.New("offline")
			}
			if len(a.Entries) > 1 {
				return AppendReply{}, context.DeadlineExceeded
			}
			if len(a.Entries) == 1 {
				last.Store(a.Entries[0].Idx)
			}
		}
		return ack(id, a), nil
	}}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, tr, peers...)
	start(t, n)
	for range 3 {
		if _, err := n.Submit(t.Context(), Entry{Op: OpSet, Key: "x", Val: strings.Repeat("a", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	offline.Store(false)
	await(t, func() bool { return last.Load() == 4 })
}

func TestRepairRetriesOnlyLaggingPeer(t *testing.T) {
	var healthyCalls atomic.Int32
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	tr := fakeRPC{append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
		r := ack(id, a)
		if id == peers[1] {
			healthyCalls.Add(1)
		} else if a.PrevLogIndex == 1 {
			select {
			case <-ctx.Done():
				return AppendReply{}, ctx.Err()
			case <-release:
			}
			r.Success, r.ConflictIndex = false, 1
		}
		return r, nil
	}}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, tr, peers...)
	n.HeartbeatInterval, n.RequestTimeout = time.Hour, 5*time.Second
	a := AppendArgs{ClusterID: n.membership.ClusterID, LeaderID: peers[1], Term: 1,
		Entries: []Entry{{Idx: 1, Term: 1, Op: OpSet, Key: "k", Val: "old"}}}
	if r, err := n.AppendEntries(t.Context(), a); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	start(t, n)
	// Let the first majority finish, then reject the slow peer's prefix.
	await(t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		return !n.sending[1]
	})
	before := healthyCalls.Load()
	unblock()
	await(t, func() bool {
		n.mu.Lock()
		defer n.mu.Unlock()
		return n.matchIndex[0] == 2 && !n.sending[1]
	})
	if extra := healthyCalls.Load() - before; extra != 0 {
		t.Fatalf("repair sent %d redundant RPCs to the current peer", extra)
	}
}

// An old-term majority is insufficient until the election no-op reaches a majority.
func TestCurrentTermRequiredForCommit(t *testing.T) {
	// Fill a transport batch so peers can acknowledge the old prefix separately.
	prefix := make([]Entry, 128)
	for i := range prefix {
		prefix[i] = Entry{Idx: uint64(i + 1), Term: 1, Op: OpSet, Key: "k", Val: "prior"}
	}
	var mu sync.Mutex
	stored := make(map[string]uint64)
	var withheld atomic.Int32
	var allowNoop atomic.Bool
	tr := fakeRPC{append: func(_ context.Context, id string, a AppendArgs) (AppendReply, error) {
		mu.Lock()
		defer mu.Unlock()
		r := ack(id, a)
		if a.PrevLogIndex > stored[id] {
			r.Success, r.ConflictIndex = false, stored[id]+1
			return r, nil
		}
		for _, e := range a.Entries {
			if e.Term == a.Term && !allowNoop.Load() {
				withheld.Add(1)
				return AppendReply{}, context.DeadlineExceeded
			}
			stored[id] = e.Idx
		}
		return r, nil
	}}
	s := &recordingStore{}
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), s, tr, peers...)
	a := AppendArgs{ClusterID: n.membership.ClusterID, LeaderID: peers[0], Term: 1, Entries: prefix}
	if r, err := n.AppendEntries(t.Context(), a); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	n.storage.beforeSync = func(h HardState) error {
		if h.CommitIndex > 0 && h.CommitIndex <= uint64(len(prefix)) {
			t.Errorf("committed prior-term prefix directly at %d", h.CommitIndex)
		}
		return nil
	}
	n.Run()
	campaign(n)
	await(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return stored[peers[0]] == 128 && stored[peers[1]] == 128 && withheld.Load() >= 4
	})
	if st := n.Status(); st.LastIndex != 129 || st.CommitIndex != 0 || s.LastIdx() != 0 {
		t.Fatal("old entries became visible without a current-term majority", st)
	}
	allowNoop.Store(true)
	await(t, func() bool { return n.Status().Writable })
	n.Close()
	if s.List()["k"] != "prior" || s.LastIdx() != 129 || s.entries[128] != (Entry{Term: 2, Idx: 129, Op: OpNoop}) {
		t.Fatal("new leader did not commit the prefix with its no-op", n.Status())
	}
}

func TestReceiverChecksWholeBatchBeforeReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	n := openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	a := AppendArgs{Term: 1, ClusterID: n.membership.ClusterID, LeaderID: peers[0], Entries: []Entry{{Idx: 1, Term: 1, Op: OpNoop}, {Idx: 2, Term: 1, Op: OpSet, Key: "k", Val: "original"}}, LeaderCommit: 1}
	if r, err := n.AppendEntries(t.Context(), a); err != nil || !r.Success {
		t.Fatal(r, err)
	}
	a.Term = 2
	a.Entries[1].Val = "different"
	if r, err := n.AppendEntries(t.Context(), a); err != nil || r.Success {
		t.Fatal("accepted conflicting data in same entry term", r, err)
	}
	a.Entries[1].Term = 2
	a.Entries = append(a.Entries, Entry{Idx: 4, Term: 2, Op: OpNoop})
	if r, err := n.AppendEntries(t.Context(), a); err != nil || r.Success {
		t.Fatal("accepted gap", r, err)
	}
	n.Close()
	n = openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	if st := n.Status(); st.Term != 2 || st.CommitIndex != 1 || st.LastIndex != 2 || n.log[2].Val != "original" {
		t.Fatal(st)
	}
}
