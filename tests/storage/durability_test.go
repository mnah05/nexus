package internal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
	"mnah/nexus/internal/raft"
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
		if err := first.ApplyRaft("SET", uint64(i+1), 1, "x", "value"); err != nil {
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
		if err := kv.ApplyRaft("SET", 1, 1, "k", "v"); err != nil {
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

	writeFileCase := func(name string, data []byte) struct {
		name  string
		setup func(t *testing.T) string
	} {
		return struct {
			name  string
			setup func(t *testing.T) string
		}{
			name: name,
			setup: func(t *testing.T) string {
				p := filepath.Join(t.TempDir(), "invalid.db")
				if err := os.WriteFile(p, data, 0600); err != nil {
					t.Fatal(err)
				}
				return p
			},
		}
	}

	mutateCase := func(name string, fn func(tx *bolt.Tx) error) struct {
		name  string
		setup func(t *testing.T) string
	} {
		return struct {
			name  string
			setup func(t *testing.T) string
		}{
			name: name,
			setup: func(t *testing.T) string {
				return mutateValidDB(t, fn)
			},
		}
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
		writeFileCase("zero-length file", nil),
		writeFileCase("garbage bytes", []byte("not a valid bbolt database")),
		mutateCase("missing metadata bucket", func(tx *bolt.Tx) error {
			return tx.DeleteBucket([]byte("metadata"))
		}),
		mutateCase("missing data bucket", func(tx *bolt.Tx) error {
			return tx.DeleteBucket([]byte("data"))
		}),
		mutateCase("missing last_applied_index", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Delete([]byte("last_applied_index"))
		}),
		mutateCase("missing last_applied_term", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Delete([]byte("last_applied_term"))
		}),
		mutateCase("missing schema_version", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Delete([]byte("schema_version"))
		}),
		mutateCase("missing history_hash", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Delete([]byte("history_hash"))
		}),
		mutateCase("corrupt last_applied_index", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Put([]byte("last_applied_index"), []byte("bad"))
		}),
		mutateCase("corrupt last_applied_term", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Put([]byte("last_applied_term"), []byte("bad"))
		}),
		mutateCase("corrupt history_hash", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Put([]byte("history_hash"), []byte("bad"))
		}),
		mutateCase("wrong schema_version", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Put([]byte("schema_version"), encodeU64(999))
		}),
		mutateCase("nonzero index with zero term", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("metadata")).Put([]byte("last_applied_term"), encodeU64(0))
		}),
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

func TestValidateHistory(t *testing.T) {
	prefix := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
		{Idx: 3, Term: 2, Op: raft.OpSet, Key: "a", Val: "10"},
	}

	openWithPrefix := func(t *testing.T, entries []raft.Entry) (*KV, string) {
		t.Helper()
		p := filepath.Join(t.TempDir(), "history.db")
		kv, err := NewKV(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if err := kv.ApplyRaft(string(e.Op), e.Idx, e.Term, e.Key, e.Val); err != nil {
				kv.Close()
				t.Fatal(err)
			}
		}
		return kv, p
	}

	t.Run("matching history", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		if err := kv.ValidateHistory(prefix); err != nil {
			t.Fatalf("expected matching history to pass, got %v", err)
		}
	})

	t.Run("conflicting term at watermark same final state", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		conflicting := append([]raft.Entry(nil), prefix...)
		conflicting[2].Term = 9
		if err := kv.ValidateHistory(conflicting); err == nil {
			t.Fatal("expected error for conflicting term at watermark")
		}
	})

	t.Run("prefix shorter than applied watermark", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		if err := kv.ValidateHistory(prefix[:2]); err == nil {
			t.Fatal("expected error when Raft prefix is shorter than DB")
		}
	})

	t.Run("modified record in db", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		if err := kv.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("data")).Put([]byte("b"), []byte("tampered"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := kv.ValidateHistory(prefix); err == nil {
			t.Fatal("expected error for modified record")
		}
	})

	t.Run("extra record in db", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		if err := kv.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("data")).Put([]byte("extra"), []byte("x"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := kv.ValidateHistory(prefix); err == nil {
			t.Fatal("expected error for extra record")
		}
	})

	t.Run("missing record in db", func(t *testing.T) {
		kv, _ := openWithPrefix(t, prefix)
		defer kv.Close()
		if err := kv.db.Update(func(tx *bolt.Tx) error {
			return tx.Bucket([]byte("data")).Delete([]byte("b"))
		}); err != nil {
			t.Fatal(err)
		}
		if err := kv.ValidateHistory(prefix); err == nil {
			t.Fatal("expected error for missing record")
		}
	})

	t.Run("nested bucket masquerading as empty value", func(t *testing.T) {
		emptyPrefix := []raft.Entry{
			{Idx: 1, Term: 1, Op: raft.OpSet, Key: "empty", Val: ""},
		}
		kv, _ := openWithPrefix(t, emptyPrefix)
		defer kv.Close()
		if err := kv.db.Update(func(tx *bolt.Tx) error {
			data := tx.Bucket([]byte("data"))
			if err := data.Delete([]byte("empty")); err != nil {
				return err
			}
			_, err := data.CreateBucket([]byte("empty"))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		if err := kv.ValidateHistory(emptyPrefix); err == nil {
			t.Fatal("expected error for nested bucket masquerading as empty value")
		}
	})
}

func TestConsistentIndependentBackupReopen(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "primary.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()

	for i := 1; i <= 5; i++ {
		if err := kv.ApplyRaft("SET", uint64(i), 1, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}

	// Mutate primary after backup.
	if err := kv.ApplyRaft("SET", 6, 1, "k1", "updated"); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("DEL", 7, 1, "k2", ""); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("SET", 8, 2, "k8", "new"); err != nil {
		t.Fatal(err)
	}

	// Open backup independently while primary is still open.
	backup, err := NewKV(kv.snapPath)
	if err != nil {
		t.Fatalf("open backup failed: %v", err)
	}
	if backup.LastIdx() != 5 || backup.LastTerm() != 1 || backup.KeyCount() != 5 {
		backup.Close()
		t.Fatalf("unexpected backup state: idx=%d term=%d count=%d",
			backup.LastIdx(), backup.LastTerm(), backup.KeyCount())
	}
	if v, ok := backup.Get("k1"); !ok || v != "v1" {
		backup.Close()
		t.Fatalf("backup k1 = (%q, %v), want (v1, true)", v, ok)
	}
	if v, ok := backup.Get("k2"); !ok || v != "v2" {
		backup.Close()
		t.Fatalf("backup k2 = (%q, %v), want (v2, true)", v, ok)
	}
	if _, ok := backup.Get("k8"); ok {
		backup.Close()
		t.Fatal("backup should not contain k8 written after Snapshot")
	}
	if err := backup.Close(); err != nil {
		t.Fatal(err)
	}

	// Primary remains unaffected.
	if kv.LastIdx() != 8 || kv.LastTerm() != 2 || kv.KeyCount() != 5 {
		t.Fatalf("unexpected primary state: idx=%d term=%d count=%d",
			kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
	}
	if v, ok := kv.Get("k1"); !ok || v != "updated" {
		t.Fatalf("primary k1 = (%q, %v), want (updated, true)", v, ok)
	}
	if _, ok := kv.Get("k2"); ok {
		t.Fatal("primary k2 should be deleted")
	}
}

func TestBackupPublicationFailureAndInterruptedTemp(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "store.db")

	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()

	if err := kv.ApplyRaft("SET", 1, 1, "k1", "v1"); err != nil {
		t.Fatal(err)
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatal(err)
	}
	initialBackup, err := os.ReadFile(kv.snapPath)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an interrupted temp file left alongside the backup.
	tempPath := kv.snapPath + ".tmp-interrupted"
	if err := os.WriteFile(tempPath, []byte("partial interrupted write"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := kv.ApplyRaft("SET", 2, 1, "k2", "v2"); err != nil {
		t.Fatal(err)
	}
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("snapshot failed with stale temp file present: %v", err)
	}
	updatedBackup, err := os.ReadFile(kv.snapPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(initialBackup, updatedBackup) {
		t.Fatal("expected backup file to update after Snapshot")
	}

	// Deterministically inject failure after partial write via writeFileAtomic.
	writeErr := errors.New("injected partial write failure")
	if err := writeFileAtomic(kv.snapPath, func(f *os.File) error {
		if _, err := f.Write([]byte("partial data")); err != nil {
			return err
		}
		return writeErr
	}); !errors.Is(err, writeErr) {
		t.Fatalf("writeFileAtomic err = %v, want %v", err, writeErr)
	}
	afterPartialFailure, err := os.ReadFile(kv.snapPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(updatedBackup, afterPartialFailure) {
		t.Fatal("failed writeFileAtomic altered existing backup file")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if entry.Name() != filepath.Base(tempPath) && strings.Contains(entry.Name(), ".tmp-") {
			t.Fatalf("leaked temp file after failed writeFileAtomic: %s", entry.Name())
		}
	}

	// Deterministically force Snapshot rename failure by placing a directory at the target.
	renameDir := t.TempDir()
	renameKV, err := NewKV(filepath.Join(renameDir, "store.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer renameKV.Close()
	if err := renameKV.ApplyRaft("SET", 1, 1, "k1", "v1"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(renameKV.snapPath, 0700); err != nil {
		t.Fatal(err)
	}
	if err := renameKV.Snapshot(); err == nil {
		t.Fatal("expected Snapshot to fail when target path is a directory")
	}
	if info, err := os.Stat(renameKV.snapPath); err != nil || !info.IsDir() {
		t.Fatalf("expected target directory to remain intact, err=%v", err)
	}
	renameEntries, err := os.ReadDir(renameDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range renameEntries {
		if strings.Contains(entry.Name(), ".tmp-") {
			t.Fatalf("leaked temp file after failed Snapshot rename: %s", entry.Name())
		}
	}

	// Original backup remains valid and readable.
	backup, err := NewKV(kv.snapPath)
	if err != nil {
		t.Fatalf("existing backup unusable after failed publish: %v", err)
	}
	defer backup.Close()
	if v, ok := backup.Get("k2"); !ok || v != "v2" {
		t.Fatalf("backup missing k2 after failed publish: (%q, %v)", v, ok)
	}
}

func TestKVConcurrentReadsWritesBackupsAndClose(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "race.db")
	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatal(err)
	}

	writeEntered := make(chan struct{})
	releaseWrite := make(chan struct{})
	var hookOnce sync.Once
	kv.beforeCommit = func() error {
		hookOnce.Do(func() {
			close(writeEntered)
			<-releaseWrite
		})
		return nil
	}

	var wg sync.WaitGroup
	var applyMu sync.Mutex
	var stopFlag atomic.Bool
	errCh := make(chan error, 32)

	// Writers (serialized like Raft apply loop).
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 60 && !stopFlag.Load(); i++ {
				applyMu.Lock()
				_, err := testSet(kv, fmt.Sprintf("k_%d_%d", id, i), "v")
				applyMu.Unlock()
				if err != nil && !errors.Is(err, ErrClosed) {
					errCh <- fmt.Errorf("writer %d: %w", id, err)
					return
				}
			}
		}(w)
	}

	// Readers.
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 60 && !stopFlag.Load(); i++ {
				if _, _, err := kv.get(fmt.Sprintf("k_%d_%d", id, i)); err != nil && !errors.Is(err, ErrClosed) {
					errCh <- fmt.Errorf("get %d: %w", id, err)
					return
				}
				if _, err := kv.list(); err != nil && !errors.Is(err, ErrClosed) {
					errCh <- fmt.Errorf("list %d: %w", id, err)
					return
				}
				if _, _, err := kv.stats(); err != nil && !errors.Is(err, ErrClosed) {
					errCh <- fmt.Errorf("stats %d: %w", id, err)
					return
				}
			}
		}(r)
	}

	// Backups.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5 && !stopFlag.Load(); i++ {
			if err := kv.Snapshot(); err != nil && !errors.Is(err, ErrClosed) {
				errCh <- fmt.Errorf("snapshot: %w", err)
				return
			}
		}
	}()

	// Lock contention check while primary is still open.
	if other, err := NewKV(dbPath); err == nil {
		other.Close()
		t.Fatal("allowed second writer while primary was open")
	}

	// Wait until a write is deterministically active in beforeCommit before closing.
	<-writeEntered
	stopFlag.Store(true)
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- kv.Close()
	}()
	close(releaseWrite)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestInstallDatabase(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "installed.db")
	applied := []raft.Entry{
		{Idx: 1, Term: 1, Op: raft.OpSet, Key: "a", Val: "1"},
		{Idx: 2, Term: 1, Op: raft.OpSet, Key: "b", Val: "2"},
		{Idx: 3, Term: 2, Op: raft.OpNoop},
		{Idx: 4, Term: 2, Op: raft.OpDel, Key: "a"},
		{Idx: 5, Term: 2, Op: raft.OpSet, Key: "b", Val: "22"},
	}

	if err := InstallDatabase(target, applied); err != nil {
		t.Fatalf("InstallDatabase failed: %v", err)
	}

	// Must refuse to overwrite an existing database.
	if err := InstallDatabase(target, applied); err == nil {
		t.Fatal("InstallDatabase overwrote existing database")
	}

	kv, err := NewKV(target)
	if err != nil {
		t.Fatalf("NewKV on installed DB failed: %v", err)
	}
	defer kv.Close()

	if kv.LastIdx() != 5 || kv.LastTerm() != 2 || kv.KeyCount() != 1 {
		t.Fatalf("unexpected installed state: idx=%d term=%d count=%d",
			kv.LastIdx(), kv.LastTerm(), kv.KeyCount())
	}
	if _, ok := kv.Get("a"); ok {
		t.Fatal("expected key a to be deleted")
	}
	if v, ok := kv.Get("b"); !ok || v != "22" {
		t.Fatalf("expected b=22, got (%q, %v)", v, ok)
	}
	if err := kv.ValidateHistory(applied); err != nil {
		t.Fatalf("ValidateHistory on installed DB failed: %v", err)
	}
}

func TestExportLegacyCRLFRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.wal")
	data := "1,SET,0,plain,val\r\n" +
		"\r\n" +
		"2,SET,0,quoted,\"line1\r\nline2\"\"end\"\r\n" +
		"3,SET,0,emptyquote,\"\"\r\n" +
		"\r\n" +
		"4,SET,0,crlf,\"a\r\nb\"\r\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := ExportLegacy(path)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"plain":      "val",
		"quoted":     "line1\r\nline2\"end",
		"emptyquote": "",
		"crlf":       "a\r\nb",
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, wv := range want {
		if got[k] != wv {
			t.Fatalf("key %q: got %q, want %q", k, got[k], wv)
		}
	}
}

func TestExportLegacyRejectsInvalidEntries(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"del with non-empty val", "1,SET,0,k,v\n2,DEL,0,k,extra\n"},
		{"set with empty key", "1,SET,0,,v\n"},
		{"set with empty key masked by del", "1,SET,0,,v\n2,DEL,0,,\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "legacy.wal")
			if err := os.WriteFile(path, []byte(tc.data), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := ExportLegacy(path); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
