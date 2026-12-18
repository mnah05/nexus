package raft

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPersistentVoteAndTerm(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	const high = 1<<63 + 42
	n := openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	vote := RequestArgs{Term: high, CandidateID: "a:1", ClusterID: n.membership.ClusterID}
	if r, err := n.HandleRequestVote(t.Context(), vote); err != nil || !r.VoteGranted {
		t.Fatal(r, err)
	}
	n.Close()
	n = openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	vote.CandidateID = "b:2"
	if r, err := n.HandleRequestVote(t.Context(), vote); err != nil || r.VoteGranted || r.Term != high {
		t.Fatal(r, err)
	}
	start(t, n)
	n.Close()
	n = openTest(t, path, &recordingStore{}, fakeRPC{}, peers...)
	if n.Term() != high+1 || n.votedFor != "n:3" || n.IsLeader() || n.Status().AppliedTerm != high+1 {
		t.Fatal(n.Status())
	}
	vote.Term = high + 2
	if r, err := n.HandleRequestVote(t.Context(), vote); err != nil || r.VoteGranted {
		t.Fatal("granted stale candidate", r, err)
	}
}

func TestPersistentSuffixAndHeartbeat(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	s := &recordingStore{}
	n := openTest(t, path, s, fakeRPC{}, peers...)
	send := func(a AppendArgs, want bool) {
		t.Helper()
		a.ClusterID, a.LeaderID = n.membership.ClusterID, "a:1"
		r, err := n.HandleAppendEntries(t.Context(), a)
		if err != nil || r.Success != want {
			t.Fatal(r, err)
		}
	}
	first := WALEntry{Idx: 1, Term: 1, Op: OpSet, Key: "k", Val: "first"}
	second := WALEntry{Idx: 2, Term: 1, Op: OpSet, Key: "k", Val: "pending"}
	send(AppendArgs{Term: 1, Entries: []WALEntry{first, second}, LeaderCommit: 1}, true)
	send(AppendArgs{Term: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 2}, true)
	n.Close()
	n = openTest(t, path, s, fakeRPC{}, peers...)
	if n.Status().LastIndex != 2 || n.Status().CommitIndex != 1 || s.List()["k"] != "first" {
		t.Fatal(n.Status())
	}
	second.Term, second.Val = 2, "replacement"
	send(AppendArgs{Term: 2, PrevLogIndex: 1, PrevLogTerm: 1, Entries: []WALEntry{second}, LeaderCommit: 2}, true)
	first.Term = 3
	send(AppendArgs{Term: 3, Entries: []WALEntry{first}}, false)
	n.Close()
	s = &recordingStore{}
	n = openTest(t, path, s, fakeRPC{}, peers...)
	if n.Status().AppliedTerm != 2 || n.Status().CommitIndex != 2 || s.List()["k"] != "replacement" {
		t.Fatal(n.Status())
	}
}

func TestCommitBeforeApplyRecovery(t *testing.T) {
	for _, point := range []string{"commit", "apply"} {
		t.Run(point, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "raft")
			failure := errors.New("injected failure")
			s := &recordingStore{}
			n := openTest(t, path, s, nil)
			n.storage.beforeSync = func(h HardState) error {
				if h.CommitIndex == 2 && point == "commit" {
					return failure
				}
				return nil
			}
			s.before = func(e WALEntry) error {
				raw, err := os.ReadFile(path)
				var h HardState
				if err != nil || decodeRecord(raw, &h) != nil || h.CommitIndex < e.Idx || n.Status().CommitIndex < e.Idx {
					t.Error("application before commit sync")
				}
				if e.Idx == 2 && point == "apply" {
					return failure
				}
				return nil
			}
			start(t, n)
			if _, err := n.ReplicateEntry(t.Context(), WALEntry{Op: OpSet, Key: "k", Val: "v"}); err == nil || n.Ready() {
				t.Fatal("failure acknowledged")
			}
			n.Close()
			s.before = nil
			n = openTest(t, path, s, nil)
			if point == "commit" {
				if n.Status().CommitIndex != 1 || s.LastIdx() != 1 || len(s.List()) != 0 {
					t.Fatal(n.Status())
				}
				start(t, n)
				if s.LastIdx() != 3 || s.LastTerm() != 2 {
					t.Fatal("NOOP failed to commit pending prefix")
				}
			}
			if s.List()["k"] != "v" {
				t.Fatal("missing replay")
			}
			n.Close()
			openTest(t, path, s, nil)
		})
	}
}

func TestCorruptionAndTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	n := openTest(t, path, &recordingStore{}, nil)
	start(t, n)
	n.Close()
	data, err := os.ReadFile(path + ".log")
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{nil, data[:len(data)-1], append([]byte("X"), data[1:]...), append(data, 'X')} {
		if err := os.WriteFile(path+".log", bad, 0600); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := openStorage(path, n.membership, 0); err == nil {
			t.Fatal("accepted damaged log")
		}
		if got, err := os.ReadFile(path + ".log"); err != nil || !bytes.Equal(got, bad) {
			t.Fatal("damaged evidence changed")
		}
	}
}

func TestFailedDiskWriteStopsVotingAndReplication(t *testing.T) {
	n := openTest(t, filepath.Join(t.TempDir(), "raft"), &recordingStore{}, fakeRPC{}, peers...)
	if err := n.storage.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := n.HandleAppendEntries(t.Context(), AppendArgs{Term: 1, LeaderID: "a:1", ClusterID: n.membership.ClusterID, Entries: []WALEntry{{Idx: 1, Term: 1, Op: OpNoop}}})
	if err == nil || r.Success || n.Ready() {
		t.Fatal("acknowledged failed disk write")
	}
	if v, err := n.HandleRequestVote(t.Context(), RequestArgs{Term: 2, CandidateID: "a:1", ClusterID: n.membership.ClusterID}); err == nil || v.VoteGranted {
		t.Fatal("voted after failure")
	}
}

func TestHigherTermHeartbeatPersists(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft")
	release := make(chan struct{})
	tr := fakeRPC{append: func(ctx context.Context, id string, a AppendArgs) (AppendReply, error) {
		r := ack(id, a)
		if id == "b:2" {
			select {
			case <-ctx.Done():
				return AppendReply{}, ctx.Err()
			case <-release:
			}
			r.Term = 8
		}
		return r, nil
	}}
	n := openTest(t, path, &recordingStore{}, tr, peers...)
	n.Config.RequestTimeout = 5 * time.Second
	start(t, n)
	if _, err := n.ReplicateEntry(t.Context(), WALEntry{Op: OpSet, Key: "k"}); err != nil {
		t.Fatal(err)
	}
	close(release)
	await(t, func() bool { return n.Term() == 8 && !n.IsLeader() })
	n.Close()
	if openTest(t, path, &recordingStore{}, tr, peers...).Term() != 8 {
		t.Fatal("late higher term lost")
	}
}
