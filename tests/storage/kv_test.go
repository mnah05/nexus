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

	// Nonconsecutive indices simulating Raft internal entries (config/NOOP) between commands.
	if err := kv.ApplyCommand("SET", 3, 1, "k1", "v1"); err != nil {
		t.Fatalf("apply k1 failed: %v", err)
	}
	if err := kv.ApplyCommand("SET", 4, 1, "k2", "v2"); err != nil {
		t.Fatalf("apply k2 failed: %v", err)
	}

	// Trigger backup snapshot
	if err := kv.Snapshot(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}

	if err := kv.ApplyCommand("SET", 7, 2, "k3", "v3"); err != nil {
		t.Fatalf("apply k3 failed: %v", err)
	}
	if err := kv.ApplyCommand("DEL", 10, 2, "k1", ""); err != nil {
		t.Fatalf("apply del k1 failed: %v", err)
	}

	if kv.LastIdx() != 10 || kv.LastTerm() != 2 {
		t.Fatalf("watermark = (%d,%d), want (10,2)", kv.LastIdx(), kv.LastTerm())
	}
	if _, ok := kv.Get("k1"); ok {
		t.Fatalf("k1 should be deleted")
	}
	if v, ok := kv.Get("k3"); !ok || v != "v3" {
		t.Fatalf("expected k3=v3, got %s, ok=%v", v, ok)
	}
}

func TestKVRecoveryPreservesWatermark(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "recovery.db")

	kv1, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}

	if err := kv1.ApplyCommand("SET", 2, 1, "user:1", "alice"); err != nil {
		t.Fatal(err)
	}
	if err := kv1.ApplyCommand("SET", 5, 1, "user:2", "bob"); err != nil {
		t.Fatal(err)
	}
	if err := kv1.Snapshot(); err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}
	if err := kv1.ApplyCommand("SET", 8, 2, "user:3", "charlie"); err != nil {
		t.Fatal(err)
	}
	if err := kv1.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	kv2, err := NewKV(dbPath)
	if err != nil {
		t.Fatalf("recovery NewKV failed: %v", err)
	}
	defer kv2.Close()

	if v, ok := kv2.Get("user:1"); !ok || v != "alice" {
		t.Fatalf("expected user:1=alice, got %s", v)
	}
	if v, ok := kv2.Get("user:2"); !ok || v != "bob" {
		t.Fatalf("expected user:2=bob, got %s", v)
	}
	if v, ok := kv2.Get("user:3"); !ok || v != "charlie" {
		t.Fatalf("expected user:3=charlie, got %s", v)
	}

	if err := kv2.ApplyCommand("SET", 12, 2, "user:4", "dave"); err != nil {
		t.Fatalf("expected higher nonconsecutive idx 12 to succeed: %v", err)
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

	var nextIdx uint64
	for i := 0; i < 1000; i++ {
		nextIdx++
		if err := kv.ApplyCommand("SET", nextIdx, 1, fmt.Sprintf("init_%d", i), fmt.Sprintf("val_%d", i)); err != nil {
			t.Fatalf("init set failed: %v", err)
		}
	}

	var wg sync.WaitGroup
	var applyMu sync.Mutex
	errChan := make(chan error, 502)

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
				nextIdx++
				err := kv.ApplyCommand("SET", nextIdx, 1, key, val)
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

	if kv.KeyCount() != 1500 {
		t.Fatalf("expected 1500 keys, got %d", kv.KeyCount())
	}
}

func TestKVConcurrentSnapshotTimingAndClose(t *testing.T) {
	kv, err := NewKV(filepath.Join(t.TempDir(), "timing.db"))
	if err != nil {
		t.Fatal(err)
	}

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

	if err := kv.ApplyCommand("SET", 1, 1, "persisted", "yes"); err != nil {
		t.Fatal(err)
	}
	if err := kv.SetTiming(20 * time.Millisecond); err != nil {
		t.Fatalf("SetTiming failed: %v", err)
	}

	eventually(t, func() bool { _, err := os.Stat(kv.snapPath); return err == nil })

	if err := kv.Close(); err != nil {
		t.Fatalf("first close failed: %v", err)
	}
	if err := kv.Close(); err != nil {
		t.Fatalf("second close failed: %v", err)
	}

	if err := kv.ApplyCommand("SET", 2, 1, "foo", "bar"); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Set after Close, got %v", err)
	}
	if err := kv.ApplyCommand("DEL", 2, 1, "foo", ""); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Del after Close, got %v", err)
	}
	if err := kv.Snapshot(); !errors.Is(err, ErrClosed) {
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

	backup, err := NewKV(kv.snapPath)
	if err != nil {
		t.Fatalf("reopen auto backup failed: %v", err)
	}
	defer backup.Close()
	if v, ok := backup.Get("persisted"); !ok || v != "yes" {
		t.Fatalf("auto backup lost value: (%q, %v)", v, ok)
	}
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
			t.Fatal("timed out waiting for condition")
		}
	}
}
