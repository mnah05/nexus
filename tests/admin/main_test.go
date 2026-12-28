package main

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunCheckValidDeployment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deployment.json")
	content := `[
		{"id":"node1","http_addr":"127.0.0.1:8001","raft_addr":"127.0.0.1:9001"},
		{"id":"node2","http_addr":"127.0.0.1:8002","raft_addr":"127.0.0.1:9002"},
		{"id":"node3","http_addr":"127.0.0.1:8003","raft_addr":"127.0.0.1:9003"}
	]`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"check", path}, &out); err != nil {
		t.Fatalf("run check returned error: %v", err)
	}
	if !strings.Contains(out.String(), "node1") || !strings.Contains(out.String(), "9001") {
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

func TestRunExportLegacyRaft(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "node")
	raw := `{
		"NodeID": "127.0.0.1:8001",
		"ClusterID": "abc",
		"CurrentTerm": 2,
		"VotedFor": "127.0.0.1:8001",
		"CommitIndex": 4,
		"Log": [
			{"Idx": 1, "Term": 1, "Op": "NOOP", "Key": "", "Val": ""},
			{"Idx": 2, "Term": 1, "Op": "SET", "Key": "a", "Val": "1"},
			{"Idx": 3, "Term": 2, "Op": "SET", "Key": "b", "Val": "2"},
			{"Idx": 4, "Term": 2, "Op": "DEL", "Key": "a", "Val": ""},
			{"Idx": 5, "Term": 2, "Op": "SET", "Key": "uncommitted", "Val": "nope"}
		]
	}`
	if err := os.WriteFile(base+".raft", []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"export-raft", base}, &out); err != nil {
		t.Fatalf("export-raft failed: %v", err)
	}
	var got map[string]string
	if err := json.Unmarshal(out.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal export-raft output: %v", err)
	}
	want := map[string]string{"b": "2"}
	if !maps.Equal(got, want) {
		t.Fatalf("export-raft got %v, want %v", got, want)
	}
}
