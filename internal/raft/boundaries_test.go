package raft

import (
	"context"
	"errors"
	"path/filepath"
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
	go func() { _, err := n.ReplicateEntry(ctx, Entry{Op: OpSet, Key: "k"}); result <- err }()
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
	go func() { _, err := n.ReplicateEntry(t.Context(), Entry{Op: OpSet, Key: "key"}); done <- err }()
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
		if _, err := n.ReplicateEntry(t.Context(), Entry{Op: OpSet, Key: "x", Val: strings.Repeat("a", 1<<20)}); err != nil {
			t.Fatal(err)
		}
	}
	offline.Store(false)
	await(t, func() bool { return last.Load() == 4 })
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
