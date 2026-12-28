package internal

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

type testFileSnapshot struct {
	exists bool
	data   []byte
}

func snapshotFile(t *testing.T, path string) testFileSnapshot {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return testFileSnapshot{}
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return testFileSnapshot{exists: true, data: b}
}

func assertFilesUnchanged(t *testing.T, before map[string]testFileSnapshot) {
	t.Helper()
	for path, want := range before {
		got := snapshotFile(t, path)
		if got.exists != want.exists || !bytes.Equal(got.data, want.data) {
			t.Fatalf("file %s changed during migrate", path)
		}
	}
}

func writeLegacyWAL(t *testing.T, path string, entries []raft.Entry) {
	t.Helper()
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	for _, e := range entries {
		rec := []string{
			strconv.FormatUint(e.Idx, 10),
			string(e.Op),
			strconv.FormatUint(e.Term, 10),
			strings.ReplaceAll(e.Key, "\r\n", "\r\r\n"),
			strings.ReplaceAll(e.Val, "\r\n", "\r\r\n"),
		}
		if err := w.Write(rec); err != nil {
			t.Fatalf("write csv record: %v", err)
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		t.Fatalf("flush csv: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatalf("write WAL %s: %v", path, err)
	}
}

func writeLegacySnap(t *testing.T, path string, snap Snapshot[string]) {
	t.Helper()
	data, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snapshot: %v", err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write snapshot %s: %v", path, err)
	}
}

func writeRaftState(t *testing.T, path string, state raft.HardState) {
	t.Helper()
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal raft state: %v", err)
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatalf("write raft state %s: %v", path, err)
	}
}

func testMembership(t *testing.T, id string, peers ...string) raft.Membership {
	t.Helper()
	m, err := raft.NewMembership(id, peers)
	if err != nil {
		t.Fatalf("NewMembership: %v", err)
	}
	return m
}

func verifyMigratedDB(t *testing.T, base string, wantIdx, wantTerm uint64, wantState map[string]string) {
	t.Helper()
	kv, err := NewKV(base + ".db")
	if err != nil {
		t.Fatalf("NewKV(%s.db): %v", base, err)
	}
	defer kv.Close()
	if kv.LastIdx() != wantIdx || kv.LastTerm() != wantTerm {
		t.Fatalf("got watermark (%d,%d), want (%d,%d)", kv.LastIdx(), kv.LastTerm(), wantIdx, wantTerm)
	}
	got := kv.List()
	if wantState == nil {
		wantState = map[string]string{}
	}
	if !maps.Equal(got, wantState) {
		t.Fatalf("migrated state mismatch: got %v, want %v", got, wantState)
	}
}

func TestMigrateEmpty(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	writeLegacyWAL(t, base, nil)
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID:    m.ID,
		ClusterID: m.ClusterID,
	})
	before := map[string]testFileSnapshot{
		base:           snapshotFile(t, base),
		base + ".snap": snapshotFile(t, base+".snap"),
		base + ".raft": snapshotFile(t, base+".raft"),
	}

	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate empty failed: %v", err)
	}
	assertFilesUnchanged(t, before)
	verifyMigratedDB(t, base, 0, 0, map[string]string{})
}

func TestMigrateWALOnly(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003")
	log := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
		{Idx: 3, Term: 2, Op: raft.OpDel, Key: "a"},
	}
	writeLegacyWAL(t, base, log)
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID:      m.ID,
		ClusterID:   m.ClusterID,
		CurrentTerm: 2,
		VotedFor:    "127.0.0.1:8002",
		CommitIndex: 3,
		Log:         log,
	})
	before := map[string]testFileSnapshot{
		base:           snapshotFile(t, base),
		base + ".snap": snapshotFile(t, base+".snap"),
		base + ".raft": snapshotFile(t, base+".raft"),
	}

	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate WAL-only failed: %v", err)
	}
	assertFilesUnchanged(t, before)
	verifyMigratedDB(t, base, 3, 2, map[string]string{"b": "2"})
}

func TestMigrateSnapshotAndWAL(t *testing.T) {
	t.Run("overlap", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		m := testMembership(t, "127.0.0.1:8001")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "k1", Val: "v1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: "k2", Val: "v2"},
			{Idx: 3, Term: 2, Op: raft.OpSet, Key: "k1", Val: "v1-new"},
			{Idx: 4, Term: 2, Op: raft.OpSet, Key: "k3", Val: "v3"},
		}
		writeLegacySnap(t, base+".snap", Snapshot[string]{
			LastIdx: 2, LastTerm: 1, Entries: raft.StateAt(log[:2]),
		})
		writeLegacyWAL(t, base, log[1:]) // overlaps index 2
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 4, Log: log,
		})
		before := map[string]testFileSnapshot{
			base:           snapshotFile(t, base),
			base + ".snap": snapshotFile(t, base+".snap"),
			base + ".raft": snapshotFile(t, base+".raft"),
		}

		if err := Migrate(base, m); err != nil {
			t.Fatalf("Migrate overlap failed: %v", err)
		}
		assertFilesUnchanged(t, before)
		verifyMigratedDB(t, base, 4, 2, raft.StateAt(log))
	})

	t.Run("contiguous_no_overlap", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		m := testMembership(t, "127.0.0.1:8001")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "k1", Val: "v1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: "k2", Val: "v2"},
			{Idx: 3, Term: 2, Op: raft.OpDel, Key: "k2"},
		}
		writeLegacySnap(t, base+".snap", Snapshot[string]{
			LastIdx: 2, LastTerm: 1, Entries: raft.StateAt(log[:2]),
		})
		writeLegacyWAL(t, base, log[2:])
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 3, Log: log,
		})

		if err := Migrate(base, m); err != nil {
			t.Fatalf("Migrate contiguous failed: %v", err)
		}
		verifyMigratedDB(t, base, 3, 2, raft.StateAt(log))
	})

	t.Run("snapshot_only", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		m := testMembership(t, "127.0.0.1:8001")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "only", Val: "snap"},
		}
		writeLegacySnap(t, base+".snap", Snapshot[string]{
			LastIdx: 1, LastTerm: 1, Entries: raft.StateAt(log),
		})
		writeLegacyWAL(t, base, nil)
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log,
		})

		if err := Migrate(base, m); err != nil {
			t.Fatalf("Migrate snapshot-only failed: %v", err)
		}
		verifyMigratedDB(t, base, 1, 1, map[string]string{"only": "snap"})
	})
}

func TestMigrateNoopOverwriteDeleteUnicodeSpecialBytes(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpNoop},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "k", Val: "first"},
		{Idx: 3, Term: 1, Op: raft.OpSet, Key: "k", Val: "second"},
		{Idx: 4, Term: 1, Op: raft.OpSet, Key: "gone", Val: "temp"},
		{Idx: 5, Term: 1, Op: raft.OpDel, Key: "gone"},
		{Idx: 6, Term: 2, Op: raft.OpNoop},
		{Idx: 7, Term: 2, Op: raft.OpSet, Key: "uni-🔑-日本語", Val: "hello, \"world\"\r\nline2\nline3\t🚀"},
		{Idx: 8, Term: 2, Op: raft.OpSet, Key: "empty", Val: ""},
		{Idx: 9, Term: 2, Op: raft.OpSet, Key: "crlf", Val: "a\r\nb\r\r\nc"},
	}
	writeLegacySnap(t, base+".snap", Snapshot[string]{
		LastIdx: 3, LastTerm: 1, Entries: raft.StateAt(log[:3]),
	})
	writeLegacyWAL(t, base, log[2:])
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: uint64(len(log)), Log: log,
	})

	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate special bytes failed: %v", err)
	}
	verifyMigratedDB(t, base, 9, 2, raft.StateAt(log))
}

func TestMigrateCommittedAheadPreservesAppliedWatermark(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
		{Idx: 3, Term: 2, Op: raft.OpSet, Key: "c", Val: "3"},
		{Idx: 4, Term: 2, Op: raft.OpSet, Key: "d", Val: "4"},
		{Idx: 5, Term: 3, Op: raft.OpSet, Key: "e", Val: "5"},
	}
	writeLegacySnap(t, base+".snap", Snapshot[string]{
		LastIdx: 2, LastTerm: 1, Entries: raft.StateAt(log[:2]),
	})
	writeLegacyWAL(t, base, log[2:3]) // applied through 3, committed through 5
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 3, CommitIndex: 5, Log: log,
	})

	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate with commit ahead failed: %v", err)
	}
	verifyMigratedDB(t, base, 3, 2, raft.StateAt(log[:3]))
}

func TestMigrateUncommittedSuffix(t *testing.T) {
	t.Run("allowed_when_wal_stops_at_commit", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		m := testMembership(t, "127.0.0.1:8001")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
			{Idx: 3, Term: 2, Op: raft.OpSet, Key: "uncommitted", Val: "no"},
		}
		writeLegacyWAL(t, base, log[:2])
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 2, Log: log,
		})

		if err := Migrate(base, m); err != nil {
			t.Fatalf("Migrate with uncommitted suffix failed: %v", err)
		}
		verifyMigratedDB(t, base, 2, 1, raft.StateAt(log[:2]))
	})

	t.Run("rejected_when_wal_includes_uncommitted", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		m := testMembership(t, "127.0.0.1:8001")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
			{Idx: 2, Term: 2, Op: raft.OpSet, Key: "uncommitted", Val: "no"},
		}
		writeLegacyWAL(t, base, log)
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 1, Log: log,
		})

		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error when WAL contains uncommitted entry")
		}
		if _, err := os.Lstat(base + ".db"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination db should not exist, err=%v", err)
		}
	})
}

func TestMigrateRejectsCorruptMismatchTorn(t *testing.T) {
	m := testMembership(t, "127.0.0.1:8001", "127.0.0.1:8002")
	validLog := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
		{Idx: 3, Term: 2, Op: raft.OpSet, Key: "c", Val: "3"},
	}

	cases := []struct {
		name  string
		setup func(t *testing.T, base string)
	}{
		{
			name: "torn_wal",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base, []byte("1,SET,1,a,1"), 0600)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "malformed_csv",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base, []byte("1,SET,1,a\n"), 0600)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "committed_gap_between_snapshot_and_wal",
			setup: func(t *testing.T, base string) {
				writeLegacySnap(t, base+".snap", Snapshot[string]{LastIdx: 1, LastTerm: 1, Entries: raft.StateAt(validLog[:1])})
				writeLegacyWAL(t, base, validLog[2:]) // skips index 2
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 3, Log: validLog})
			},
		},
		{
			name: "wal_conflicts_with_raft",
			setup: func(t *testing.T, base string) {
				bad := append([]raft.Entry(nil), validLog[:1]...)
				bad[0].Val = "tampered"
				writeLegacyWAL(t, base, bad)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "wal_overlap_term_disagrees_with_snapshot",
			setup: func(t *testing.T, base string) {
				writeLegacySnap(t, base+".snap", Snapshot[string]{LastIdx: 2, LastTerm: 2, Entries: raft.StateAt(validLog[:2])})
				writeLegacyWAL(t, base, validLog[1:2])
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 2, CommitIndex: 2, Log: validLog[:2]})
			},
		},
		{
			name: "snapshot_entries_mismatch_raft",
			setup: func(t *testing.T, base string) {
				writeLegacySnap(t, base+".snap", Snapshot[string]{LastIdx: 1, LastTerm: 1, Entries: map[string]string{"a": "wrong"}})
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "snapshot_invalid_watermark",
			setup: func(t *testing.T, base string) {
				writeLegacySnap(t, base+".snap", Snapshot[string]{LastIdx: 0, LastTerm: 0, Entries: map[string]string{"a": "1"}})
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "snapshot_lone_surrogate",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base+".snap", []byte(`{"last_idx":1,"last_term":1,"entries":{"a":"\uD800"}}`), 0600)
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: validLog[:1]})
			},
		},
		{
			name: "snapshot_unknown_field",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base+".snap", []byte(`{"last_idx":0,"last_term":0,"entries":{},"extra":1}`), 0600)
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
			},
		},
		{
			name: "snapshot_invalid_utf8",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base+".snap", []byte("{\"last_idx\":0,\"last_term\":0,\"entries\":{\"k\":\"\xff\"}}"), 0600)
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
			},
		},
		{
			name: "snapshot_trailing_garbage",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base+".snap", []byte(`{"last_idx":0,"last_term":0,"entries":{}} trailing`), 0600)
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
			},
		},
		{
			name: "snapshot_malformed_json",
			setup: func(t *testing.T, base string) {
				_ = os.WriteFile(base+".snap", []byte(`{"last_idx":0,"last_term":0,"entries":{`), 0600)
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
			},
		},
		{
			name: "raft_missing",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
			},
		},
		{
			name: "raft_trailing_data",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
				data, _ := json.Marshal(raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
				_ = os.WriteFile(base+".raft", append(data, []byte(" {}")...), 0600)
			},
		},
		{
			name: "raft_identity_mismatch",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: "127.0.0.1:8002", ClusterID: m.ClusterID})
			},
		},
		{
			name: "raft_invalid_vote",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, VotedFor: "127.0.0.1:9999"})
			},
		},
		{
			name: "raft_commit_past_log",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 2, Log: validLog[:1]})
			},
		},
		{
			name: "raft_term_past_current",
			setup: func(t *testing.T, base string) {
				writeLegacyWAL(t, base, nil)
				writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 3, Log: validLog})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "node")
			tc.setup(t, base)
			before := map[string]testFileSnapshot{
				base:           snapshotFile(t, base),
				base + ".snap": snapshotFile(t, base+".snap"),
				base + ".raft": snapshotFile(t, base+".raft"),
			}
			if err := Migrate(base, m); err == nil {
				t.Fatalf("expected error for case %s", tc.name)
			}
			assertFilesUnchanged(t, before)
			if _, err := os.Lstat(base + ".db"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("destination db should not exist for %s, err=%v", tc.name, err)
			}
		})
	}
}

func TestMigrateRejectsLockedWALAndReleasesLockOnError(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{{Idx: 1, Term: 1, Op: raft.OpSet, Key: "k", Val: "v"}}
	writeLegacyWAL(t, base, log)
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log,
	})

	f, err := os.OpenFile(base, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := Migrate(base, m); err == nil {
		f.Close()
		t.Fatal("expected error when legacy WAL is locked")
	}
	_ = f.Close()

	// After the external lock is released, migration succeeds.
	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate after unlock failed: %v", err)
	}
	verifyMigratedDB(t, base, 1, 1, map[string]string{"k": "v"})
}

func TestMigrateRejectsDuplicateDestination(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{{Idx: 1, Term: 1, Op: raft.OpSet, Key: "k", Val: "v"}}
	writeLegacyWAL(t, base, log)
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log,
	})

	if err := Migrate(base, m); err != nil {
		t.Fatalf("first Migrate failed: %v", err)
	}
	beforeDB := snapshotFile(t, base+".db")
	if err := Migrate(base, m); err == nil {
		t.Fatal("expected duplicate Migrate to fail")
	}
	afterDB := snapshotFile(t, base+".db")
	if !bytes.Equal(beforeDB.data, afterDB.data) {
		t.Fatal("existing destination db was modified")
	}
}

func TestMigrateRejectsUnsafeFiles(t *testing.T) {
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{{Idx: 1, Term: 1, Op: raft.OpSet, Key: "k", Val: "v"}}

	t.Run("wal_symlink", func(t *testing.T) {
		dir := t.TempDir()
		realWAL := filepath.Join(dir, "real")
		base := filepath.Join(dir, "node")
		writeLegacyWAL(t, realWAL, log)
		writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log})
		if err := os.Symlink(realWAL, base); err != nil {
			t.Fatal(err)
		}
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for symlink WAL")
		}
	})

	t.Run("snap_symlink", func(t *testing.T) {
		dir := t.TempDir()
		realSnap := filepath.Join(dir, "real.snap")
		base := filepath.Join(dir, "node")
		writeLegacyWAL(t, base, log)
		writeLegacySnap(t, realSnap, Snapshot[string]{LastIdx: 1, LastTerm: 1, Entries: raft.StateAt(log)})
		writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log})
		if err := os.Symlink(realSnap, base+".snap"); err != nil {
			t.Fatal(err)
		}
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for symlink snapshot")
		}
	})

	t.Run("raft_symlink", func(t *testing.T) {
		dir := t.TempDir()
		realRaft := filepath.Join(dir, "real.raft")
		base := filepath.Join(dir, "node")
		writeLegacyWAL(t, base, log)
		writeRaftState(t, realRaft, raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log})
		if err := os.Symlink(realRaft, base+".raft"); err != nil {
			t.Fatal(err)
		}
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for symlink raft state")
		}
	})

	t.Run("wal_directory", func(t *testing.T) {
		dir := t.TempDir()
		base := filepath.Join(dir, "node")
		if err := os.Mkdir(base, 0700); err != nil {
			t.Fatal(err)
		}
		writeRaftState(t, base+".raft", raft.HardState{NodeID: m.ID, ClusterID: m.ClusterID})
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for directory WAL")
		}
	})
}

func TestMigrateRejectsOversizedRaftLogEntries(t *testing.T) {
	m := testMembership(t, "127.0.0.1:8001")
	oversizedKey := strings.Repeat("k", bolt.MaxKeySize+1)
	maxKey := strings.Repeat("m", bolt.MaxKeySize)

	t.Run("committed_unapplied_oversized_set", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "ok", Val: "1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: oversizedKey, Val: "too-big"},
		}
		writeLegacyWAL(t, base, log[:1])
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 2, Log: log,
		})
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for oversized committed-but-unapplied SET entry")
		}
		if _, err := os.Lstat(base + ".db"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination db should not exist, err=%v", err)
		}
	})

	t.Run("committed_unapplied_oversized_del", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "ok", Val: "1"},
			{Idx: 2, Term: 1, Op: raft.OpDel, Key: oversizedKey},
		}
		writeLegacyWAL(t, base, log[:1])
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 2, Log: log,
		})
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for oversized committed-but-unapplied DEL entry")
		}
		if _, err := os.Lstat(base + ".db"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination db should not exist, err=%v", err)
		}
	})

	t.Run("uncommitted_oversized_set", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "ok", Val: "1"},
			{Idx: 2, Term: 1, Op: raft.OpSet, Key: oversizedKey, Val: "too-big"},
		}
		writeLegacyWAL(t, base, log[:1])
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log,
		})
		if err := Migrate(base, m); err == nil {
			t.Fatal("expected error for oversized uncommitted SET entry")
		}
		if _, err := os.Lstat(base + ".db"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("destination db should not exist, err=%v", err)
		}
	})

	t.Run("max_key_size_allowed", func(t *testing.T) {
		base := filepath.Join(t.TempDir(), "node")
		log := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: maxKey, Val: "fits"},
		}
		writeLegacyWAL(t, base, log)
		writeRaftState(t, base+".raft", raft.HardState{
			NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 1, Log: log,
		})
		if err := Migrate(base, m); err != nil {
			t.Fatalf("Migrate should allow key of exact MaxKeySize %d: %v", bolt.MaxKeySize, err)
		}
		verifyMigratedDB(t, base, 1, 1, map[string]string{maxKey: "fits"})
	})
}

func TestMigrateSafeRetryWithStaleTempFile(t *testing.T) {
	base := filepath.Join(t.TempDir(), "node")
	m := testMembership(t, "127.0.0.1:8001")
	log := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
	}
	writeLegacyWAL(t, base, log)
	writeRaftState(t, base+".raft", raft.HardState{
		NodeID: m.ID, ClusterID: m.ClusterID, CurrentTerm: 1, CommitIndex: 2, Log: log,
	})
	staleTmp := base + ".db.tmp-interrupted"
	if err := os.WriteFile(staleTmp, []byte("partial garbage"), 0600); err != nil {
		t.Fatal(err)
	}

	if err := Migrate(base, m); err != nil {
		t.Fatalf("Migrate with stale temp file failed: %v", err)
	}
	verifyMigratedDB(t, base, 2, 1, raft.StateAt(log))
}

func TestExportLegacyPreservesStandaloneCRLF(t *testing.T) {
	base := filepath.Join(t.TempDir(), "standalone")
	// Legacy standalone csv.Writer emitted literal CRLF inside quoted values.
	raw := "1,SET,0,k,\"line1\r\nline2\"\n"
	if err := os.WriteFile(base, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacy(base)
	if err != nil {
		t.Fatalf("ExportLegacy failed: %v", err)
	}
	if got["k"] != "line1\r\nline2" {
		t.Fatalf("got %q, want %q", got["k"], "line1\r\nline2")
	}

	if err := os.WriteFile(base+".raft", []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExportLegacy(base); err == nil {
		t.Fatal("expected ExportLegacy to reject directory with .raft file")
	}
}
