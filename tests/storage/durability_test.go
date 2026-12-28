package internal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestExclusiveDBAcrossSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	first, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	for i := 0; i < 2; i++ {
		if other, err := NewKV(path); err == nil {
			other.Close()
			t.Fatal("allowed two writers")
		}
		if err := first.ApplyCommand("SET", uint64(i*2+1), 1, "x", "value"); err != nil {
			t.Fatal(err)
		}
		if err := first.Snapshot(); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{path, path + ".snap"} {
			info, err := os.Stat(name)
			if err != nil || info.Mode().Perm()&0077 != 0 {
				t.Fatal("expected private data file", name, err)
			}
		}
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	if v, ok := second.Get("x"); !ok || v != "value" {
		t.Fatal("lost value")
	}
}

func TestCorruptAndInvalidDatabaseRejected(t *testing.T) {
	makeValidDB := func(t *testing.T) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "store.db")
		kv, err := NewKV(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := kv.ApplyCommand("SET", 3, 1, "k", "v"); err != nil {
			t.Fatal(err)
		}
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
		return p
	}

	mutateValidDB := func(t *testing.T, fn func(tx *bolt.Tx) error) string {
		t.Helper()
		p := makeValidDB(t)
		db, err := bolt.Open(p, 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		err = db.Update(fn)
		closeErr := db.Close()
		if err != nil {
			t.Fatal(err)
		}
		if closeErr != nil {
			t.Fatal(closeErr)
		}
		return p
	}

	encodeU64 := func(v uint64) []byte {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], v)
		return buf[:]
	}

	cases := []struct {
		name  string
		setup func(t *testing.T) string
	}{
		{"zero-length file", func(t *testing.T) string {
			p := filepath.Join(t.TempDir(), "invalid.db")
			_ = os.WriteFile(p, nil, 0600)
			return p
		}},
		{"garbage bytes", func(t *testing.T) string {
			p := filepath.Join(t.TempDir(), "invalid.db")
			_ = os.WriteFile(p, []byte("not a valid bbolt database"), 0600)
			return p
		}},
		{"missing metadata bucket", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.DeleteBucket([]byte("metadata")) })
		}},
		{"missing data bucket", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.DeleteBucket([]byte("data")) })
		}},
		{"missing last_applied_index", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.Bucket([]byte("metadata")).Delete([]byte("last_applied_index")) })
		}},
		{"missing last_applied_term", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.Bucket([]byte("metadata")).Delete([]byte("last_applied_term")) })
		}},
		{"missing schema_version", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.Bucket([]byte("metadata")).Delete([]byte("schema_version")) })
		}},
		{"unexpected extra metadata key", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error { return tx.Bucket([]byte("metadata")).Put([]byte("extra"), []byte("x")) })
		}},
		{"old schema version 1 rejected", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("metadata")).Put([]byte("schema_version"), encodeU64(1))
			})
		}},
		{"nonzero index with zero term", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("metadata")).Put([]byte("last_applied_term"), encodeU64(0))
			})
		}},
		{"non-empty data at index 0", func(t *testing.T) string {
			return mutateValidDB(t, func(tx *bolt.Tx) error {
				if err := tx.Bucket([]byte("metadata")).Put([]byte("last_applied_index"), encodeU64(0)); err != nil {
					return err
				}
				return tx.Bucket([]byte("metadata")).Put([]byte("last_applied_term"), encodeU64(0))
			})
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := tc.setup(t)
			if kv, err := NewKV(path); err == nil {
				kv.Close()
				t.Fatalf("accepted invalid database for %s", tc.name)
			}
		})
	}
}

func TestConsistentIndependentBackupReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "primary.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()

	for i := 1; i <= 5; i++ {
		if err := kv.ApplyCommand("SET", uint64(i*2), 1, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	if err := kv.ApplyCommand("SET", 12, 1, "k1", "updated"); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyCommand("DEL", 14, 1, "k2", ""); err != nil {
		t.Fatal(err)
	}

	backup, err := NewKV(kv.snapPath)
	if err != nil {
		t.Fatalf("reopen backup failed: %v", err)
	}
	defer backup.Close()
	if backup.LastIdx() != 10 || backup.LastTerm() != 1 {
		t.Fatalf("backup watermark = (%d,%d), want (10,1)", backup.LastIdx(), backup.LastTerm())
	}
	if v, ok := backup.Get("k1"); !ok || v != "v1" {
		t.Fatalf("backup k1 = (%q,%v), want (v1,true)", v, ok)
	}
	if v, ok := backup.Get("k2"); !ok || v != "v2" {
		t.Fatalf("backup k2 = (%q,%v), want (v2,true)", v, ok)
	}
}

func TestKVMarkUnavailableFailsClosed(t *testing.T) {
	kv, err := NewKV(filepath.Join(t.TempDir(), "fail.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()

	if err := kv.ApplyCommand("SET", 1, 1, "k", "v"); err != nil {
		t.Fatal(err)
	}

	boom := errors.New("disk I/O failure")
	kv.MarkUnavailable(boom)

	if !errors.Is(kv.Failure(), boom) {
		t.Fatalf("Failure() = %v, want %v", kv.Failure(), boom)
	}
	if err := kv.ApplyCommand("SET", 2, 1, "k2", "v2"); !errors.Is(err, boom) {
		t.Fatalf("ApplyCommand after failure = %v, want %v", err, boom)
	}
	if _, _, err := kv.get("k"); !errors.Is(err, boom) {
		t.Fatalf("get after failure = %v, want %v", err, boom)
	}
	if _, err := kv.list(); !errors.Is(err, boom) {
		t.Fatalf("list after failure = %v, want %v", err, boom)
	}
	if _, err := kv.OpenSnapshot(); !errors.Is(err, boom) {
		t.Fatalf("OpenSnapshot after failure = %v, want %v", err, boom)
	}
}
