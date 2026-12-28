package internal

import (
	"maps"
	"os"
	"path/filepath"
	"testing"
)

func TestExportLegacyStandalone(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "wal.log")
	wal := "1,SET,0,a,1\n2,SET,0,b,\"line1\r\nline2\"\n3,DEL,0,a,\n"
	if err := os.WriteFile(base, []byte(wal), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacy(base)
	if err != nil {
		t.Fatalf("ExportLegacy failed: %v", err)
	}
	want := map[string]string{"b": "line1\r\nline2"}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// Presence of .raft rejects standalone export.
	if err := os.WriteFile(base+".raft", []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExportLegacy(base); err == nil {
		t.Fatal("expected error when .raft file exists")
	}
}

func TestExportLegacyRaft(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "node1")
	valid := `{
		"NodeID": "127.0.0.1:8001",
		"ClusterID": "cluster1",
		"CurrentTerm": 3,
		"VotedFor": "127.0.0.1:8001",
		"CommitIndex": 4,
		"Log": [
			{"Idx": 1, "Term": 1, "Op": "NOOP", "Key": "", "Val": ""},
			{"Idx": 2, "Term": 1, "Op": "SET", "Key": "k1", "Val": "v1"},
			{"Idx": 3, "Term": 2, "Op": "SET", "Key": "k2", "Val": "v2"},
			{"Idx": 4, "Term": 3, "Op": "DEL", "Key": "k1", "Val": ""},
			{"Idx": 5, "Term": 3, "Op": "SET", "Key": "tail", "Val": "ignored"}
		]
	}`
	if err := os.WriteFile(base+".raft", []byte(valid), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacyRaft(base)
	if err != nil {
		t.Fatalf("ExportLegacyRaft failed: %v", err)
	}
	want := map[string]string{"k2": "v2"}
	if !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	// Invalid commit index rejected.
	bad := `{"CurrentTerm":1,"CommitIndex":2,"Log":[]}`
	badBase := filepath.Join(dir, "bad")
	if err := os.WriteFile(badBase+".raft", []byte(bad), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExportLegacyRaft(badBase); err == nil {
		t.Fatal("expected error for invalid commit index")
	}

	// Non-contiguous index rejected.
	gap := `{"CurrentTerm":1,"CommitIndex":1,"Log":[{"Idx":2,"Term":1,"Op":"SET","Key":"k","Val":"v"}]}`
	gapBase := filepath.Join(dir, "gap")
	if err := os.WriteFile(gapBase+".raft", []byte(gap), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ExportLegacyRaft(gapBase); err == nil {
		t.Fatal("expected error for non-contiguous legacy log")
	}
}
