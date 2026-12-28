package main

import (
	"os"
	"path/filepath"
	"testing"

	"mnah/nexus/internal/consensus"
)

func TestResolveConfig(t *testing.T) {
	t.Run("single node defaults", func(t *testing.T) {
		env := func(k string) string { return "" }
		cfg, err := resolveConfig(nil, env)
		if err != nil {
			t.Fatalf("resolveConfig returned unexpected error: %v", err)
		}
		if cfg.NodeID != "node1" || cfg.HTTPAddr != "127.0.0.1:8080" || cfg.RaftAddr != "127.0.0.1:9080" || !cfg.Bootstrap {
			t.Fatalf("unexpected defaults: %+v", cfg)
		}
	})

	t.Run("explicit env config", func(t *testing.T) {
		env := func(k string) string {
			switch k {
			case "NODE_ID":
				return "node2"
			case "HTTP_ADDR":
				return "127.0.0.1:8002"
			case "RAFT_ADDR":
				return "127.0.0.1:9002"
			case "DATA_DIR":
				return "/tmp/n2"
			case "BOOTSTRAP":
				return "false"
			case "CLUSTER_MEMBERS":
				return "node1=127.0.0.1:8001@127.0.0.1:9001,node2=127.0.0.1:8002@127.0.0.1:9002,node3=127.0.0.1:8003@127.0.0.1:9003"
			}
			return ""
		}
		cfg, err := resolveConfig(nil, env)
		if err != nil {
			t.Fatalf("resolveConfig failed: %v", err)
		}
		if cfg.NodeID != "node2" || cfg.HTTPAddr != "127.0.0.1:8002" || cfg.RaftAddr != "127.0.0.1:9002" || cfg.DataDir != "/tmp/n2" || cfg.Bootstrap || len(cfg.Members) != 3 {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("mismatched local member rejected", func(t *testing.T) {
		env := func(k string) string {
			switch k {
			case "NODE_ID":
				return "node1"
			case "HTTP_ADDR":
				return "127.0.0.1:8009"
			case "RAFT_ADDR":
				return "127.0.0.1:9001"
			case "CLUSTER_MEMBERS":
				return "node1=127.0.0.1:8001@127.0.0.1:9001"
			}
			return ""
		}
		if _, err := resolveConfig(nil, env); err == nil {
			t.Fatal("expected error for mismatched HTTP_ADDR and member entry")
		}
	})

	t.Run("invalid bootstrap value rejected", func(t *testing.T) {
		env := func(k string) string {
			if k == "BOOTSTRAP" {
				return "maybe"
			}
			return ""
		}
		if _, err := resolveConfig(nil, env); err == nil {
			t.Fatal("expected error for invalid BOOTSTRAP value")
		}
	})

	t.Run("manifest file accepted", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "cluster.json")
		if err := os.WriteFile(p, []byte(`[{"id":"node1","http_addr":"127.0.0.1:8001","raft_addr":"127.0.0.1:9001"}]`), 0600); err != nil {
			t.Fatal(err)
		}
		env := func(k string) string {
			switch k {
			case "NODE_ID":
				return "node1"
			case "HTTP_ADDR":
				return "127.0.0.1:8001"
			case "RAFT_ADDR":
				return "127.0.0.1:9001"
			case "NEXUS_MEMBERSHIP":
				return p
			}
			return ""
		}
		cfg, err := resolveConfig(nil, env)
		if err != nil {
			t.Fatalf("resolveConfig with manifest failed: %v", err)
		}
		if len(cfg.Members) != 1 || cfg.Members[0].ID != "node1" {
			t.Fatalf("unexpected members: %+v", cfg.Members)
		}
	})
}

func TestCheckDataDir(t *testing.T) {
	t.Run("missing dir allowed", func(t *testing.T) {
		if err := checkDataDir(filepath.Join(t.TempDir(), "missing")); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid files allowed", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"kv.db", "raft.db", "kv.db.snap"} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("ok"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Mkdir(filepath.Join(dir, consensus.SnapshotsDir), 0755); err != nil {
			t.Fatal(err)
		}
		if err := checkDataDir(dir); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("file instead of data dir rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "notadir")
		if err := os.WriteFile(p, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := checkDataDir(p); err == nil {
			t.Fatal("expected error for regular file as data dir")
		}
	})

	t.Run("directory at kv.db rejected", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, "kv.db"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := checkDataDir(dir); err == nil {
			t.Fatal("expected error for directory at kv.db")
		}
	})

	t.Run("file at snapshots dir rejected", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, consensus.SnapshotsDir), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := checkDataDir(dir); err == nil {
			t.Fatal("expected error for regular file at snapshots path")
		}
	})
}

func TestDemoConfigAndReplaceEnv(t *testing.T) {
	cfg := consensus.Config{
		NodeID:   "node1",
		HTTPAddr: "127.0.0.1:8001",
		RaftAddr: "127.0.0.1:9001",
		DataDir:  "/tmp/nexus_cluster/node1",
		Members:  demoMembers,
	}
	if !demoConfig(cfg) {
		t.Fatal("expected valid demo config to be accepted")
	}
	cfg.DataDir = "/tmp/other"
	if demoConfig(cfg) {
		t.Fatal("expected wrong data dir to be rejected")
	}

	updates := map[string]string{"HTTP_ADDR": "127.0.0.1:8002", "NODE_ID": "node2"}
	out := replaceEnv([]string{"HTTP_ADDR=127.0.0.1:8001", "FOO=bar"}, updates)
	if len(updates) != 2 {
		t.Fatalf("replaceEnv mutated caller's map: %v", updates)
	}
	if len(out) != 3 {
		t.Fatalf("unexpected env len: %v", out)
	}
}
