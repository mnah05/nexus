package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveConfig(t *testing.T) {
	t.Run("defaults match PORT", func(t *testing.T) {
		env := func(k string) string {
			if k == "PORT" {
				return "9001"
			}
			return ""
		}
		walPath, port, m, err := resolveConfig(nil, env)
		if err != nil {
			t.Fatalf("resolveConfig returned unexpected error: %v", err)
		}
		if walPath != "wal.log" || port != "9001" || m.ID != "localhost:9001" {
			t.Fatalf("got (%q, %q, %q), want (%q, %q, %q)", walPath, port, m.ID, "wal.log", "9001", "localhost:9001")
		}
	})

	t.Run("matching NODE_ID and PORT", func(t *testing.T) {
		env := func(k string) string {
			switch k {
			case "PORT":
				return "8001"
			case "NODE_ID":
				return "localhost:8001"
			}
			return ""
		}
		_, port, m, err := resolveConfig([]string{"/tmp/test.wal"}, env)
		if err != nil {
			t.Fatalf("resolveConfig returned unexpected error: %v", err)
		}
		if port != "8001" || m.ID != "localhost:8001" {
			t.Fatalf("got (%q, %q), want (%q, %q)", port, m.ID, "8001", "localhost:8001")
		}
	})

	t.Run("mismatched NODE_ID port and PORT rejected", func(t *testing.T) {
		env := func(k string) string {
			switch k {
			case "PORT":
				return "8001"
			case "NODE_ID":
				return "localhost:8002"
			}
			return ""
		}
		if _, _, _, err := resolveConfig(nil, env); err == nil {
			t.Fatal("expected error for mismatched PORT and NODE_ID port")
		}
	})
}

func TestCheckFiles(t *testing.T) {
	t.Run("fresh directory allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := checkFiles(p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("zero-byte orphan wal allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p, nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err != nil {
			t.Fatalf("expected 0-byte orphan wal to be allowed, got: %v", err)
		}
	})

	t.Run("non-empty orphan wal rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for non-empty orphan wal")
		}
	})

	t.Run("orphan raft file rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p+".raft", nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan .raft file")
		}
	})

	t.Run("orphan snap file rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p+".snap", nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan .snap file")
		}
	})

	t.Run("zero-byte wal with snap rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p, nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p+".snap", nil, 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for 0-byte wal combined with .snap")
		}
	})

	t.Run("wal and raft pair allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.WriteFile(p, []byte("data"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p+".raft", []byte("state"), 0644); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}

func TestReplaceEnvDoesNotMutateInput(t *testing.T) {
	updates := map[string]string{
		"PORT":    "8002",
		"NODE_ID": "localhost:8002",
	}
	_ = replaceEnv([]string{"PORT=8001", "FOO=bar"}, updates)
	if len(updates) != 2 || updates["PORT"] != "8002" || updates["NODE_ID"] != "localhost:8002" {
		t.Fatalf("replaceEnv mutated caller's map: %v", updates)
	}
}
