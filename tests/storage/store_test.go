package internal

import (
	"bytes"
	"errors"
	"maps"
	"path/filepath"
	"testing"
)

func TestKVGetSetOverwriteDelNonconsecutive(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "ops.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}
	defer kv.Close()

	if kv.KeyCount() != 0 || kv.LastIdx() != 0 || kv.LastTerm() != 0 {
		t.Fatalf("unexpected empty state: count=%d idx=%d term=%d",
			kv.KeyCount(), kv.LastIdx(), kv.LastTerm())
	}
	if v, ok := kv.Get("missing"); ok || v != "" {
		t.Fatalf("expected missing key, got (%q, %v)", v, ok)
	}
	if l := kv.List(); l == nil || len(l) != 0 {
		t.Fatalf("expected empty non-nil list, got %v", l)
	}

	// Simulate HashiCorp Raft log: 1=config, 2=NOOP, 3=SET, 4=SET, 5=NOOP, 6=DEL.
	if err := kv.ApplyCommand("SET", 3, 1, "foo", "bar"); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyCommand("SET", 4, 1, "foo", "baz"); err != nil {
		t.Fatal(err)
	}
	if v, ok := kv.Get("foo"); !ok || v != "baz" {
		t.Fatalf("expected (baz, true), got (%q, %v)", v, ok)
	}

	special := "line1\r\nline2,\"quoted\"\r\r\nutf8:✓"
	if err := kv.ApplyCommand("SET", 6, 2, "empty", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyCommand("SET", 9, 2, "special", special); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyCommand("DEL", 12, 3, "foo", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyCommand("DEL", 13, 3, "never-set", ""); err != nil {
		t.Fatal(err)
	}

	want := map[string]string{
		"empty":   "",
		"special": special,
	}
	if got := kv.List(); !maps.Equal(got, want) {
		t.Fatalf("List() = %v, want %v", got, want)
	}
	if cnt, idx, err := kv.stats(); err != nil || cnt != 2 || idx != 13 {
		t.Fatalf("stats() = (%d, %d, %v), want (2, 13, nil)", cnt, idx, err)
	}
	if kv.LastTerm() != 3 {
		t.Fatalf("LastTerm() = %d, want 3", kv.LastTerm())
	}
}

func TestKVValidationBoundaries(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "validate.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}

	if err := kv.ApplyCommand("SET", 3, 2, "k", "v"); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		op       string
		idx      uint64
		term     uint64
		key, val string
	}{
		{"empty op", "", 4, 2, "k", "v"},
		{"unknown op", "PUT", 4, 2, "k", "v"},
		{"noop rejected", "NOOP", 4, 2, "", ""},
		{"lowercase op", "set", 4, 2, "k", "v"},
		{"zero index", "SET", 0, 2, "k", "v"},
		{"duplicate index", "SET", 3, 2, "k", "v2"},
		{"decreasing index", "SET", 2, 2, "k", "v2"},
		{"zero term", "SET", 4, 0, "k", "v2"},
		{"decreasing term", "SET", 4, 1, "k", "v2"},
		{"set empty key", "SET", 4, 2, "", "v"},
		{"del empty key", "DEL", 4, 2, "", ""},
		{"del non-empty val", "DEL", 4, 2, "k", "extra"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := kv.ApplyCommand(tc.op, tc.idx, tc.term, tc.key, tc.val); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if kv.LastIdx() != 3 || kv.LastTerm() != 2 || kv.KeyCount() != 1 {
				t.Fatalf("state mutated by invalid op %s: idx=%d term=%d count=%d",
					tc.name, kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
			}
		})
	}

	// Nonconsecutive higher index succeeds.
	if err := kv.ApplyCommand("SET", 8, 2, "k2", "v2"); err != nil {
		t.Fatalf("nonconsecutive index 8 failed: %v", err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestKVSnapshotAndRestore(t *testing.T) {
	srcPath := filepath.Join(t.TempDir(), "src.db")
	src, err := NewKV(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	if err := src.ApplyCommand("SET", 3, 1, "alpha", "1"); err != nil {
		t.Fatal(err)
	}
	if err := src.ApplyCommand("SET", 7, 2, "beta", "2"); err != nil {
		t.Fatal(err)
	}

	handle, err := src.OpenSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Write concurrently from a separate goroutine (matching HashiCorp Raft where
	// FSMSnapshot.Persist runs concurrently with FSM.Apply). bbolt forbids holding
	// a read tx and write tx on the same goroutine when mmap needs to grow.
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- src.ApplyCommand("SET", 10, 2, "gamma", "3")
	}()

	var buf bytes.Buffer
	if _, err := handle.WriteTo(&buf); err != nil {
		handle.Release()
		t.Fatal(err)
	}
	handle.Release()
	// Release must be idempotent.
	handle.Release()

	if err := <-writeDone; err != nil {
		t.Fatalf("concurrent write failed: %v", err)
	}

	dstPath := filepath.Join(t.TempDir(), "dst.db")
	dst, err := NewKVForRecovery(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()

	if err := dst.RestoreSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatalf("RestoreSnapshot failed: %v", err)
	}
	want := map[string]string{"alpha": "1", "beta": "2"}
	if got := dst.List(); !maps.Equal(got, want) {
		t.Fatalf("restored List() = %v, want %v", got, want)
	}
	if dst.LastIdx() != 7 || dst.LastTerm() != 2 {
		t.Fatalf("restored watermark = (%d,%d), want (7,2)", dst.LastIdx(), dst.LastTerm())
	}

	// Corrupt snapshot stream must be rejected without destroying live dst state.
	if err := dst.RestoreSnapshot(bytes.NewReader([]byte("corrupt bytes"))); err == nil {
		t.Fatal("expected error for corrupt snapshot restore")
	}
	if got := dst.List(); !maps.Equal(got, want) {
		t.Fatalf("live state changed after failed restore: %v", got)
	}
}

func TestKVFaultHooksRollbackAfterReopen(t *testing.T) {
	hooks := []struct {
		name string
		set  func(kv *KV, fn func() error)
	}{
		{"beforeMutation", func(kv *KV, fn func() error) { kv.beforeMutation = fn }},
		{"afterMutation", func(kv *KV, fn func() error) { kv.afterMutation = fn }},
		{"beforeCommit", func(kv *KV, fn func() error) { kv.beforeCommit = fn }},
	}

	for _, h := range hooks {
		t.Run(h.name, func(t *testing.T) {
			dbPath := filepath.Join(t.TempDir(), "hook.db")
			kv, err := NewKV(dbPath)
			if err != nil {
				t.Fatalf("NewKV failed: %v", err)
			}
			if err := kv.ApplyCommand("SET", 2, 1, "a", "1"); err != nil {
				t.Fatal(err)
			}

			sentinel := errors.New("injected " + h.name + " failure")
			h.set(kv, func() error { return sentinel })

			if err := kv.ApplyCommand("SET", 5, 1, "b", "2"); !errors.Is(err, sentinel) {
				t.Fatalf("expected sentinel error from %s on SET, got %v", h.name, err)
			}
			if err := kv.ApplyCommand("DEL", 5, 1, "a", ""); !errors.Is(err, sentinel) {
				t.Fatalf("expected sentinel error from %s on DEL, got %v", h.name, err)
			}
			h.set(kv, nil)

			if _, ok := kv.Get("b"); ok {
				t.Fatalf("%s: rolled-back key b is visible", h.name)
			}
			if kv.LastIdx() != 2 || kv.LastTerm() != 1 {
				t.Fatalf("%s: unexpected watermark (%d,%d)", h.name, kv.LastIdx(), kv.LastTerm())
			}
			if err := kv.Close(); err != nil {
				t.Fatal(err)
			}

			reopened, err := NewKV(dbPath)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			if err := reopened.ApplyCommand("SET", 5, 1, "c", "3"); err != nil {
				t.Fatalf("%s: subsequent apply failed: %v", h.name, err)
			}
		})
	}
}
