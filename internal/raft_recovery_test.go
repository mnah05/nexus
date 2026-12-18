package internal

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func TestRaftRecoveryAcrossKVSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	for round := 1; round <= 3; round++ {
		kv, err := NewKV(path)
		if err != nil {
			t.Fatal(err)
		}
		n, err := raft.OpenNode(t.Context(), "n:1", []string{"peer:2", "other:3"}, kv, raft.NewHTTPTransport(time.Second), path+".raft")
		if err != nil {
			t.Fatal(err)
		}
		if kv.NextIdx() != uint64(round) {
			t.Fatalf("unexpected next index %d", kv.NextIdx())
		}
		v, ok := kv.Get("key")
		if round == 2 && (!ok || v != "blue") {
			t.Fatal("missing snapshot value")
		}
		if round == 3 && ok {
			t.Fatal("delete lost after restart")
		}
		if round < 3 {
			args := raft.AppendArgs{Term: 1, LeaderID: "peer:2", ClusterID: n.Status().ClusterID, LeaderCommit: 1, Entries: []raft.WALEntry{{Idx: 1, Term: 1, Op: raft.OpSet, Key: "key", Val: "blue"}}}
			if round == 2 {
				args.PrevLogIndex, args.PrevLogTerm, args.LeaderCommit = 1, 1, 2
				args.Entries = []raft.WALEntry{{Idx: 2, Term: 1, Op: raft.OpDel, Key: "key"}}
			}
			if r, err := n.AppendEntries(t.Context(), args); err != nil || !r.Success {
				t.Fatal(r, err)
			}
		}
		if round < 3 {
			eventually(t, func() bool { return n.Status().AppliedIndex == uint64(round) })
		}
		if round == 1 {
			if err := kv.Snapshot(); err != nil {
				t.Fatal(err)
			}
		}
		n.Close()
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRaftRefusesLegacyKVWithoutHistory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	kv, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	if err = kv.ApplyRaft("SET", 1, 1, "legacy", "data"); err != nil {
		t.Fatal(err)
	}
	if n, err := raft.OpenNode(t.Context(), "n:1", []string{"peer:2", "other:3"}, kv, raft.NewHTTPTransport(time.Second), path+".raft"); err == nil {
		n.Close()
		t.Fatal("accepted nonempty KV without Raft history")
	}
}

func TestRaftRecoveryPreservesCRLF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.wal")
	const value = "first\r\nsecond\nthird"
	for round := 0; round < 2; round++ {
		kv, err := NewKV(path)
		if err != nil {
			t.Fatal(err)
		}
		n, err := raft.OpenNode(t.Context(), "n:1", []string{"peer:2", "other:3"}, kv, raft.NewHTTPTransport(time.Second), path+".raft")
		if err != nil {
			kv.Close()
			t.Fatal(err)
		}
		if round == 0 {
			r, err := n.AppendEntries(t.Context(), raft.AppendArgs{Term: 1, LeaderID: "peer:2", ClusterID: n.Status().ClusterID, LeaderCommit: 1, Entries: []raft.WALEntry{{Idx: 1, Term: 1, Op: raft.OpSet, Key: "key", Val: value}}})
			if err != nil || !r.Success {
				t.Fatal(r, err)
			}
		}
		eventually(t, func() bool { return n.Status().AppliedIndex == 1 })
		if v, _ := kv.Get("key"); v != value {
			t.Fatalf("value changed to %q", v)
		}
		n.Close()
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRaftRefusesMismatchedTimelineTerm(t *testing.T) {
	dirA := filepath.Join(t.TempDir(), "node.wal")
	dirB := filepath.Join(t.TempDir(), "node.wal")
	for _, tc := range []struct {
		path string
		term uint64
		val  string
	}{
		{dirA, 2, "from-a"},
		{dirB, 5, "from-b"},
	} {
		kv, err := NewKV(tc.path)
		if err != nil {
			t.Fatal(err)
		}
		n, err := raft.OpenNode(t.Context(), "n:1", []string{"peer:2", "other:3"}, kv, raft.NewHTTPTransport(time.Second), tc.path+".raft")
		if err != nil {
			kv.Close()
			t.Fatal(err)
		}
		r, err := n.AppendEntries(t.Context(), raft.AppendArgs{
			Term:         tc.term,
			LeaderID:     "peer:2",
			ClusterID:    n.Status().ClusterID,
			LeaderCommit: 1,
			Entries:      []raft.WALEntry{{Idx: 1, Term: tc.term, Op: raft.OpSet, Key: "k", Val: tc.val}},
		})
		if err != nil || !r.Success {
			t.Fatal(r, err)
		}
		eventually(t, func() bool { return n.Status().AppliedIndex == 1 })
		n.Close()
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
	}

	// Pair KV from dirA (appliedIdx=1, term=2) with Raft from dirB (appliedIdx=1, term=5).
	mix := filepath.Join(t.TempDir(), "node.wal")
	for _, pair := range []struct{ src, dst string }{
		{dirA, mix},
		{dirB + ".raft", mix + ".raft"},
		{dirB + ".raft.log", mix + ".raft.log"},
	} {
		raw, err := os.ReadFile(pair.src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(pair.dst, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	before := map[string][]byte{}
	for _, p := range []string{mix, mix + ".raft", mix + ".raft.log"} {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		before[p] = raw
	}

	kv, err := NewKV(mix)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	if n, err := raft.OpenNode(t.Context(), "n:1", []string{"peer:2", "other:3"}, kv, raft.NewHTTPTransport(time.Second), mix+".raft"); err == nil {
		n.Close()
		t.Fatal("accepted mismatched timeline term at equal appliedIdx")
	}
	for p, want := range before {
		got, err := os.ReadFile(p)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("file %s modified on refused startup", p)
		}
	}
}

func TestKVAndWALInterruptionRecovery(t *testing.T) {
	failure := errors.New("injected io failure")
	for _, point := range []string{"beforeSync", "beforeMutation"} {
		t.Run(point, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.wal")
			kv, err := NewKV(path)
			if err != nil {
				t.Fatal(err)
			}
			n, err := raft.OpenNode(t.Context(), "n:1", nil, kv, nil, path+".raft")
			if err != nil {
				kv.Close()
				t.Fatal(err)
			}
			n.Run()
			eventually(t, func() bool { return n.Status().Writable })

			if point == "beforeSync" {
				kv.wal.beforeSync = func() error { return failure }
			} else {
				kv.beforeMutation = func() error { return failure }
			}
			if _, err := n.ReplicateEntry(t.Context(), raft.WALEntry{Op: raft.OpSet, Key: "x", Val: "v"}); err == nil {
				t.Fatal("expected replication error on apply failure")
			}
			n.Close()
			_ = kv.Close()

			kv2, err := NewKV(path)
			if err != nil {
				t.Fatal(err)
			}
			defer kv2.Close()
			n2, err := raft.OpenNode(t.Context(), "n:1", nil, kv2, nil, path+".raft")
			if err != nil {
				t.Fatal(err)
			}
			defer n2.Close()
			if v, ok := kv2.Get("x"); !ok || v != "v" {
				t.Fatalf("expected x=v after recovery, got %q (%v)", v, ok)
			}
			if kv2.LastIdx() != 2 || kv2.LastTerm() != 1 {
				t.Fatalf("unexpected watermark (%d,%d)", kv2.LastIdx(), kv2.LastTerm())
			}
			records, err := kv2.wal.ReadAll()
			if err != nil || len(records) != 2 {
				t.Fatalf("expected 2 contiguous WAL records, got %v (err=%v)", records, err)
			}
		})
	}
}

func TestMaskedWALCorruption(t *testing.T) {
	c := newCluster(t, 1)
	m := c.members[0]
	m.node.Run()
	c.leader()
	writeCommand(t, m, "set", "x", "first")
	writeCommand(t, m, "set", "x", "second")
	m.stop(t)
	raw, err := os.ReadFile(m.path)
	if err != nil {
		t.Fatal(err)
	}
	broken := bytes.Replace(raw, []byte("first"), []byte("other"), 1)
	if bytes.Equal(raw, broken) {
		t.Fatal("missing first command")
	}
	if err := os.WriteFile(m.path, broken, 0600); err != nil {
		t.Fatal(err)
	}
	kv, err := NewKV(m.path)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	if n, err := raft.OpenNode(t.Context(), m.id, nil, kv, nil, m.path+".raft"); err == nil {
		n.Close()
		t.Fatal("accepted overwritten WAL command inconsistent with retained Raft history")
	}
	if got, err := os.ReadFile(m.path); err != nil || !bytes.Equal(got, broken) {
		t.Fatal("WAL changed on rejection")
	}
}

func TestExportLegacyCRLF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "standalone")
	if err := os.WriteFile(path, []byte("1,SET,0,key,\"a\r\nb\"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacy(path)
	if err != nil || got["key"] != "a\r\nb" {
		t.Fatalf("legacy value %q, error %v", got["key"], err)
	}
}
