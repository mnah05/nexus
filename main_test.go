//go:build legacy

package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestConfig(t *testing.T) {
	env := map[string]string{"PORT": "9090"}
	read := func(k string) string { return env[k] }
	path, port, m, err := resolveConfig(nil, read)
	if err != nil || path != "wal.log" || port != "9090" || m.ID != "localhost:9090" || len(m.Peers) != 0 {
		t.Fatal(path, port, m, err)
	}
	env["PEERS"] = "b:1,c:1"
	if _, _, _, err := resolveConfig(nil, read); err == nil {
		t.Fatal("no explicit multi-voter ID")
	}
	env["NODE_ID"] = "a:1"
	path, _, m, err = resolveConfig([]string{"custom", "b:1", " c:1, a:1 "}, read)
	if err != nil || path != "custom" || m.ID != "b:1" || !slices.Equal(m.Peers, []string{"a:1", "c:1"}) {
		t.Fatal(path, m, err)
	}
	if _, _, _, err := resolveConfig([]string{"data", "b:1", " "}, read); err == nil {
		t.Fatal("accepted blank peer")
	}

	manifest := filepath.Join(t.TempDir(), "cluster.json")
	if err := os.WriteFile(manifest, []byte(`[{"id":"a:1","peers":"b:1,c:1"},{"id":"b:1","peers":"a:1,c:1"},{"id":"c:1","peers":"a:1,b:1"}]`), 0600); err != nil {
		t.Fatal(err)
	}
	env["NEXUS_MEMBERSHIP"] = manifest
	if _, _, _, err := resolveConfig([]string{"data", "b:1", "a:1,c:1"}, read); err != nil {
		t.Fatal("rejected matching deployment manifest:", err)
	}
	if _, _, _, err := resolveConfig([]string{"data", "b:1", "a:1,d:4"}, read); err == nil {
		t.Fatal("accepted mismatched deployment manifest")
	}
}
