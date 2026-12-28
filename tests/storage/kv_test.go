package internal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestKVMonotonicIndicesAcrossSnapshots(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")

	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}
	defer kv.Close()

	if kv.db == nil {
		t.Fatal("expected non-nil bbolt db handle")
	}
	if kv.snapPath != dbPath+".snap" {
		t.Fatalf("snapPath = %q, want %q", kv.snapPath, dbPath+".snap")
	}

	// Perform initial writes
	idx1, err := testSet(kv, "k1", "v1")
	if err != nil || idx1 != 1 {
		t.Fatalf("expected idx 1, got %d, err: %v", idx1, err)
	}

	idx2, err := testSet(kv, "k2", "v2")
	if err != nil || idx2 != 2 {
		t.Fatalf("expected idx 2, got %d, err: %v", idx2, err)
	}

	// Trigger backup snapshot
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	// Next write MUST NOT reset to 1
	idx3, err := testSet(kv, "k3", "v3")
	if err != nil || idx3 != 3 {
		t.Fatalf("expected idx 3 after snapshot, got %d, err: %v", idx3, err)
	}

	idx4, err := testDel(kv, "k1")
	if err != nil || idx4 != 4 {
		t.Fatalf("expected idx 4 after del, got %d, err: %v", idx4, err)
	}

	// Verify state
	if _, ok := kv.Get("k1"); ok {
		t.Fatalf("k1 should be deleted")
	}
	if v, ok := kv.Get("k3"); !ok || v != "v3" {
		t.Fatalf("expected k3=v3, got %s, ok=%v", v, ok)
	}
}

func TestKVRecoveryPreservesMonotonicIndex(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "recovery.db")

	// Phase 1: create and populate KV, snapshot, add more entries
	kv1, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}

	if _, err := testSet(kv1, "user:1", "alice"); err != nil {
		t.Fatal(err)
	}
	if _, err := testSet(kv1, "user:2", "bob"); err != nil {
		t.Fatal(err)
	}
	if err := kv1.Snapshot(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	idx3, err := testSet(kv1, "user:3", "charlie")
	if err != nil || idx3 != 3 {
		t.Fatalf("expected idx 3, got %d, err: %v", idx3, err)
	}

	if err := kv1.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	// Phase 2: recover from disk
	kv2, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("recovery NewKV failed: %v", err)
	}
	defer kv2.Close()

	// Verify recovered state
	if v, ok := kv2.Get("user:1"); !ok || v != "alice" {
		t.Fatalf("expected user:1=alice, got %s", v)
	}
	if v, ok := kv2.Get("user:2"); !ok || v != "bob" {
		t.Fatalf("expected user:2=bob, got %s", v)
	}
	if v, ok := kv2.Get("user:3"); !ok || v != "charlie" {
		t.Fatalf("expected user:3=charlie, got %s", v)
	}

	// Verify next write continues monotonically
	idx4, err := testSet(kv2, "user:4", "dave")
	if err != nil || idx4 != 4 {
		t.Fatalf("expected monotonic idx 4 on recovered store, got %d, err: %v", idx4, err)
	}
}

func TestKVNonBlockingSnapshotConcurrentWrites(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "concurrent.db")

	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}
	defer kv.Close()

	// Pre-populate with 1000 keys
	for i := 0; i < 1000; i++ {
		_, err := testSet(kv, fmt.Sprintf("init_%d", i), fmt.Sprintf("val_%d", i))
		if err != nil {
			t.Fatalf("init set failed: %v", err)
		}
	}

	var wg sync.WaitGroup
	var applyMu sync.Mutex
	writeCount := 500
	errChan := make(chan error, writeCount+2)

	// Concurrently write while triggering snapshots
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 3; i++ {
			if err := kv.Snapshot(); err != nil {
				errChan <- fmt.Errorf("snapshot error: %w", err)
			}
		}
	}()

	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				key := fmt.Sprintf("w_%d_%d", workerID, j)
				val := fmt.Sprintf("v_%d_%d", workerID, j)
				applyMu.Lock()
				_, err := testSet(kv, key, val)
				applyMu.Unlock()
				if err != nil {
					errChan <- fmt.Errorf("set error: %w", err)
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		t.Fatalf("concurrent test encountered error: %v", err)
	}

	// Verify count
	if kv.KeyCount() != 1500 {
		t.Fatalf("expected 1500 keys, got %d", kv.KeyCount())
	}
}

func TestKVConcurrentSnapshotTimingAndClose(t *testing.T) {
	kv, err := NewKV(filepath.Join(t.TempDir(), "timing.db"))
	if err != nil {
		t.Fatal(err)
	}

	// First exercise competing replacements, then race replacements with shutdown.
	for _, closing := range []bool{false, true} {
		start := make(chan struct{})
		const callers = 16
		results := make(chan error, callers)
		for i := range callers {
			go func() {
				<-start
				if closing && i%4 == 0 {
					results <- kv.Close()
					return
				}
				err := kv.SetTiming(time.Duration(i%3) * time.Hour)
				if closing && errors.Is(err, ErrClosed) {
					err = nil
				}
				results <- err
			}()
		}
		close(start)
		timeout := time.After(5 * time.Second)
		for range callers {
			select {
			case err := <-results:
				if err != nil {
					t.Fatal(err)
				}
			case <-timeout:
				t.Fatalf("snapshot worker did not stop (closing=%v)", closing)
			}
		}
	}
	if err := kv.SetTiming(time.Hour); !errors.Is(err, ErrClosed) {
		t.Fatalf("SetTiming after close returned %v, want ErrClosed", err)
	}
}

func TestKVGracefulClose(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "close.db")

	kv, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}

	if _, err := testSet(kv, "persisted", "yes"); err != nil {
		t.Fatal(err)
	}

	// Set short timing to verify snapshooter loop stops without hanging
	if err := kv.SetTiming(20 * time.Millisecond); err != nil {
		t.Fatalf("SetTiming failed: %v", err)
	}

	eventually(t, func() bool { _, err := os.Stat(kv.snapPath); return err == nil })

	if err := kv.Close(); err != nil {
		t.Fatalf("first close failed: %v", err)
	}

	// Idempotent close
	if err := kv.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}

	// Subsequent mutations and reads must be rejected with ErrClosed
	_, err = testSet(kv, "foo", "bar")
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Set after Close, got %v", err)
	}

	_, err = testDel(kv, "foo")
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Del after Close, got %v", err)
	}

	err = kv.Snapshot()
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Snapshot after Close, got %v", err)
	}

	if _, _, err := kv.get("persisted"); err == nil {
		t.Fatal("expected error on get after Close")
	}
	if _, err := kv.list(); err == nil {
		t.Fatal("expected error on list after Close")
	}
	if _, _, err := kv.stats(); err == nil {
		t.Fatal("expected error on stats after Close")
	}

	// Auto backup created before shutdown must reopen cleanly.
	backup, err := NewKV(kv.snapPath)
	if err != nil {
		t.Fatalf("reopen auto backup failed: %v", err)
	}
	defer backup.Close()
	if v, ok := backup.Get("persisted"); !ok || v != "yes" {
		t.Fatalf("auto backup lost value: (%q, %v)", v, ok)
	}
}

// Supply a synthetic committed stream for storage-only tests.
func testSet(kv *KV, key, val string) (uint64, error) {
	idx := kv.NextIdx()
	return idx, kv.ApplyRaft("SET", idx, 1, key, val)
}

func testDel(kv *KV, key string) (uint64, error) {
	idx := kv.NextIdx()
	return idx, kv.ApplyRaft("DEL", idx, 1, key, "")
}

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(6 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for !condition() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatal("timed out waiting for cluster state")
		}
	}
}
