package internal

import (
	"errors"
	"maps"
	"path/filepath"
	"testing"
)

func TestKVGetSetOverwriteDel(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "ops.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}
	defer kv.Close()

	// Empty store boundaries.
	if kv.KeyCount() != 0 || kv.LastIdx() != 0 || kv.LastTerm() != 0 || kv.NextIdx() != 1 {
		t.Fatalf("unexpected empty state: count=%d idx=%d term=%d next=%d",
			kv.KeyCount(), kv.LastIdx(), kv.LastTerm(), kv.NextIdx())
	}
	if v, ok := kv.Get("missing"); ok || v != "" {
		t.Fatalf("expected missing key, got (%q, %v)", v, ok)
	}
	if v, ok, err := kv.get("missing"); err != nil || ok || v != "" {
		t.Fatalf("get(missing) = (%q, %v, %v)", v, ok, err)
	}
	if l := kv.List(); l == nil || len(l) != 0 {
		t.Fatalf("expected empty non-nil list, got %v", l)
	}
	if l, err := kv.list(); err != nil || l == nil || len(l) != 0 {
		t.Fatalf("list() = (%v, %v)", l, err)
	}
	if cnt, idx, err := kv.stats(); err != nil || cnt != 0 || idx != 0 {
		t.Fatalf("stats() = (%d, %d, %v)", cnt, idx, err)
	}

	// SET and overwrite.
	if err := kv.ApplyRaft("SET", 1, 1, "foo", "bar"); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("SET", 2, 1, "foo", "baz"); err != nil {
		t.Fatal(err)
	}
	if v, ok := kv.Get("foo"); !ok || v != "baz" {
		t.Fatalf("expected (baz, true), got (%q, %v)", v, ok)
	}

	// Empty value and special bytes.
	special := "line1\r\nline2,\"quoted\"\r\r\nutf8:✓"
	if err := kv.ApplyRaft("SET", 3, 1, "empty", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("SET", 4, 1, "special", special); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := kv.get("empty"); err != nil || !ok || v != "" {
		t.Fatalf("get(empty) = (%q, %v, %v)", v, ok, err)
	}
	if v, ok, err := kv.get("special"); err != nil || !ok || v != special {
		t.Fatalf("get(special) = (%q, %v, %v)", v, ok, err)
	}

	// NOOP advances watermark without altering data.
	if err := kv.ApplyRaft("NOOP", 5, 2, "", ""); err != nil {
		t.Fatal(err)
	}
	if kv.LastIdx() != 5 || kv.LastTerm() != 2 || kv.KeyCount() != 3 {
		t.Fatalf("unexpected state after NOOP: idx=%d term=%d count=%d",
			kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
	}

	// DEL, repeated DEL, and DEL of never-set key.
	if err := kv.ApplyRaft("DEL", 6, 2, "foo", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("DEL", 7, 2, "foo", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("DEL", 8, 2, "never-set", ""); err != nil {
		t.Fatal(err)
	}
	if _, ok := kv.Get("foo"); ok {
		t.Fatal("foo should be deleted")
	}

	want := map[string]string{
		"empty":   "",
		"special": special,
	}
	if got := kv.List(); !maps.Equal(got, want) {
		t.Fatalf("List() = %v, want %v", got, want)
	}
	if cnt, idx, err := kv.stats(); err != nil || cnt != 2 || idx != 8 {
		t.Fatalf("stats() = (%d, %d, %v), want (2, 8, nil)", cnt, idx, err)
	}
}

func TestKVValidationBoundaries(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "validate.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}

	if err := kv.ApplyRaft("SET", 1, 2, "k", "v"); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name     string
		op       string
		idx      uint64
		term     uint64
		key, val string
	}{
		{"empty op", "", 2, 2, "k", "v"},
		{"unknown op", "PUT", 2, 2, "k", "v"},
		{"lowercase op", "set", 2, 2, "k", "v"},
		{"zero index", "SET", 0, 2, "k", "v"},
		{"duplicate index", "SET", 1, 2, "k", "v2"},
		{"gap index", "SET", 3, 2, "k", "v2"},
		{"zero term", "SET", 2, 0, "k", "v2"},
		{"decreasing term", "SET", 2, 1, "k", "v2"},
		{"set empty key", "SET", 2, 2, "", "v"},
		{"del empty key", "DEL", 2, 2, "", ""},
		{"del non-empty val", "DEL", 2, 2, "k", "extra"},
		{"noop non-empty key", "NOOP", 2, 2, "k", ""},
		{"noop non-empty val", "NOOP", 2, 2, "", "v"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := kv.ApplyRaft(tc.op, tc.idx, tc.term, tc.key, tc.val); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if kv.LastIdx() != 1 || kv.LastTerm() != 2 || kv.KeyCount() != 1 {
				t.Fatalf("state mutated by invalid op %s: idx=%d term=%d count=%d",
					tc.name, kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
			}
			if v, ok := kv.Get("k"); !ok || v != "v" {
				t.Fatalf("value changed by invalid op %s: (%q, %v)", tc.name, v, ok)
			}
		})
	}

	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewKV(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.LastIdx() != 1 || reopened.LastTerm() != 2 || reopened.KeyCount() != 1 {
		t.Fatalf("unexpected reopened state: idx=%d term=%d count=%d",
			reopened.LastIdx(), reopened.LastTerm(), reopened.KeyCount())
	}
	if v, ok := reopened.Get("k"); !ok || v != "v" {
		t.Fatalf("unexpected reopened value: (%q, %v)", v, ok)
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

			if err := kv.ApplyRaft("SET", 1, 1, "a", "1"); err != nil {
				t.Fatal(err)
			}

			sentinel := errors.New("injected " + h.name + " failure")
			h.set(kv, func() error { return sentinel })

			// Failed SET must roll back.
			if err := kv.ApplyRaft("SET", 2, 1, "b", "2"); !errors.Is(err, sentinel) {
				t.Fatalf("expected sentinel error from %s on SET, got %v", h.name, err)
			}
			// Failed DEL must roll back.
			if err := kv.ApplyRaft("DEL", 2, 1, "a", ""); !errors.Is(err, sentinel) {
				t.Fatalf("expected sentinel error from %s on DEL, got %v", h.name, err)
			}

			h.set(kv, nil)

			if _, ok := kv.Get("b"); ok {
				t.Fatalf("%s: rolled-back key b is visible", h.name)
			}
			if v, ok := kv.Get("a"); !ok || v != "1" {
				t.Fatalf("%s: expected a=1 after rollback, got (%q, %v)", h.name, v, ok)
			}
			if kv.LastIdx() != 1 || kv.LastTerm() != 1 || kv.KeyCount() != 1 {
				t.Fatalf("%s: unexpected state after rollback: idx=%d term=%d count=%d",
					h.name, kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
			}

			if err := kv.Close(); err != nil {
				t.Fatal(err)
			}

			// Reopen and verify rollback persisted on disk.
			reopened, err := NewKV(dbPath)
			if err != nil {
				t.Fatalf("reopen failed: %v", err)
			}
			defer reopened.Close()

			if _, ok := reopened.Get("b"); ok {
				t.Fatalf("%s: rolled-back key b appeared after reopen", h.name)
			}
			if v, ok := reopened.Get("a"); !ok || v != "1" {
				t.Fatalf("%s: expected a=1 after reopen, got (%q, %v)", h.name, v, ok)
			}
			if reopened.LastIdx() != 1 || reopened.LastTerm() != 1 || reopened.KeyCount() != 1 {
				t.Fatalf("%s: unexpected reopened state: idx=%d term=%d count=%d",
					h.name, reopened.LastIdx(), reopened.LastTerm(), reopened.KeyCount())
			}

			// Subsequent apply at index 2 must succeed cleanly.
			if err := reopened.ApplyRaft("SET", 2, 1, "c", "3"); err != nil {
				t.Fatalf("%s: subsequent apply failed: %v", h.name, err)
			}
			if v, ok := reopened.Get("c"); !ok || v != "3" {
				t.Fatalf("%s: expected c=3, got (%q, %v)", h.name, v, ok)
			}
		})
	}
}
