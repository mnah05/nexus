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
	write := func(t *testing.T, path, content string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("fresh directory allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := checkFiles(p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("empty standalone zero-byte base allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "")
		if err := checkFiles(p); err != nil {
			t.Fatalf("expected 0-byte standalone base to be allowed, got: %v", err)
		}
	})

	t.Run("complete db and raft pair allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".db", "db")
		write(t, p+".raft", "raft")
		if err := checkFiles(p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("complete pair with backup allowed", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".db", "db")
		write(t, p+".raft", "raft")
		write(t, p+".db.snap", "snap")
		if err := checkFiles(p); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("authoritative pair allowed with legacy files untouched", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "legacy-wal")
		write(t, p+".snap", "legacy-snap")
		write(t, p+".db", "db")
		write(t, p+".raft", "raft")
		if err := checkFiles(p); err != nil {
			t.Fatalf("expected authoritative new pair to be allowed alongside legacy files, got: %v", err)
		}
	})

	t.Run("orphan db rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".db", "db")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan .db file")
		}
	})

	t.Run("orphan raft rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".raft", "raft")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan .raft file")
		}
	})

	t.Run("orphan db backup rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".db.snap", "snap")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan .db.snap file")
		}
	})

	t.Run("db and backup without raft rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".db", "db")
		write(t, p+".db.snap", "snap")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for .db and .db.snap without .raft")
		}
	})

	t.Run("non-empty legacy base rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "x")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for non-empty legacy base")
		}
	})

	t.Run("legacy base and raft without db rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "data")
		write(t, p+".raft", "state")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for legacy base and .raft without .db")
		}
	})

	t.Run("zero-byte base with raft rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "")
		write(t, p+".raft", "state")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for 0-byte base with .raft")
		}
	})

	t.Run("legacy snap alone rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p+".snap", "snap")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for orphan legacy .snap file")
		}
	})

	t.Run("zero-byte base with legacy snap rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "")
		write(t, p+".snap", "snap")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for 0-byte base combined with legacy .snap")
		}
	})

	t.Run("legacy full set without db rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		write(t, p, "wal")
		write(t, p+".snap", "snap")
		write(t, p+".raft", "raft")
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for legacy set without .db")
		}
	})

	t.Run("non-regular file rejected", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "wal.log")
		if err := os.Mkdir(p+".db", 0755); err != nil {
			t.Fatal(err)
		}
		if err := checkFiles(p); err == nil {
			t.Fatal("expected error for directory at .db path")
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
