package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mnah/nexus/internal/raft"
)

func TestRunCheckValidDeployment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deployment.json")
	content := `["localhost:8001","localhost:8002","localhost:8003"]`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"check", path}, &out); err != nil {
		t.Fatalf("run check returned error: %v", err)
	}
	if !strings.Contains(out.String(), "localhost:8001") {
		t.Fatalf("unexpected output: %s", out.String())
	}
}

func TestRunRejectsInvalidImportJSON(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"lone surrogate", `{"k":"\uD800"}`},
		{"trailing garbage", `{"k":"v"} extra`},
		{"invalid utf8", "{\"k\":\"\xff\"}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "data.json")
			if err := os.WriteFile(path, []byte(tc.data), 0644); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := run([]string{"verify", "http://127.0.0.1:1", path}, &out); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestRunMigrateCommand(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "node")
	if err := os.WriteFile(base, nil, 0600); err != nil {
		t.Fatal(err)
	}
	m, err := raft.NewMembership("127.0.0.1:8001", []string{"127.0.0.1:8002"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(raft.HardState{
		NodeID:    m.ID,
		ClusterID: m.ClusterID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(base+".raft", data, 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	// Missing args should fail with usage error.
	if err := run([]string{"migrate", base}, &out); err == nil {
		t.Fatal("expected usage error for missing node ID")
	}
	// Invalid node address should fail.
	if err := run([]string{"migrate", base, "bad-addr", "127.0.0.1:8002"}, &out); err == nil {
		t.Fatal("expected error for invalid node address")
	}
	// Wrong cluster ID (missing peer) should fail cleanly via Migrate validation.
	if err := run([]string{"migrate", base, "127.0.0.1:8001"}, &out); err == nil {
		t.Fatal("expected error for mismatched cluster ID")
	}
	// Matching membership succeeds and creates base.db.
	if err := run([]string{"migrate", base, "127.0.0.1:8001", "127.0.0.1:8002"}, &out); err != nil {
		t.Fatalf("run migrate failed: %v", err)
	}
	if _, err := os.Stat(base + ".db"); err != nil {
		t.Fatalf("expected migrated db at %s.db: %v", base, err)
	}
}
