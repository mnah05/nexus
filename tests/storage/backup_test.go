package internal

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestConcurrentAutoBackupMatchesCommittedState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	kv, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = kv.Close() }()

	if err := kv.ApplyCommand("SET", 2, 1, "k1", "v1"); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseWriter := func() { releaseOnce.Do(func() { close(release) }) }

	kv.beforeCommit = func() error {
		close(entered)
		<-release
		return nil
	}

	writeDone := make(chan struct{})
	var writeErr error
	go func() {
		defer close(writeDone)
		writeErr = kv.ApplyCommand("SET", 5, 2, "k1", "v2")
	}()
	defer func() {
		releaseWriter()
		<-writeDone
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second SET to reach beforeCommit")
	}

	if err := kv.SetTiming(10 * time.Millisecond); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(5 * time.Second)
	published := false
	for time.Now().Before(deadline) {
		info, err := os.Stat(kv.snapPath)
		if err == nil && info.Mode().IsRegular() && info.Size() > 0 {
			published = true
			break
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stat backup: %v", err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !published {
		t.Fatal("timed out waiting for automatic backup publication while Update was paused")
	}

	if err := kv.SetTiming(0); err != nil {
		t.Fatal(err)
	}

	assertBackupState(t, kv.snapPath, 2, 1, map[string]string{"k1": "v1"})

	releaseWriter()
	select {
	case <-writeDone:
		if writeErr != nil {
			t.Fatalf("second SET failed: %v", writeErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second SET to commit")
	}

	if err := kv.Snapshot(); err != nil {
		t.Fatalf("manual backup failed: %v", err)
	}

	assertBackupState(t, kv.snapPath, 5, 2, map[string]string{"k1": "v2"})
}

func TestCloseWaitsForScheduledSnapshotLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	kv, err := NewKV(path)
	if err != nil {
		t.Fatal(err)
	}

	if err := kv.ApplyCommand("SET", 1, 1, "k1", "v1"); err != nil {
		_ = kv.Close()
		t.Fatal(err)
	}

	snapLocked := true
	kv.snapMu.Lock()
	unlockSnap := func() {
		if snapLocked {
			snapLocked = false
			kv.snapMu.Unlock()
		}
	}
	defer unlockSnap()

	if err := kv.SetTiming(5 * time.Millisecond); err != nil {
		unlockSnap()
		_ = kv.Close()
		t.Fatal(err)
	}

	closeDone := make(chan struct{})
	var closeErr error
	go func() {
		defer close(closeDone)
		closeErr = kv.Close()
	}()
	defer func() {
		unlockSnap()
		<-closeDone
	}()

	select {
	case <-closeDone:
		t.Fatalf("Close returned while snapMu was still held (err=%v)", closeErr)
	case <-time.After(25 * time.Millisecond):
	}

	unlockSnap()

	select {
	case <-closeDone:
		if closeErr != nil {
			t.Fatalf("Close failed: %v", closeErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Close after releasing snapMu")
	}

	if !kv.Closed() {
		t.Fatal("expected KV to be marked closed")
	}
	if err := kv.Snapshot(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Snapshot after Close = %v, want %v", err, ErrClosed)
	}
	if kv.db != nil {
		t.Fatal("expected db handle cleared after Close")
	}
}

func assertBackupState(t *testing.T, snapPath string, wantIdx, wantTerm uint64, wantData map[string]string) {
	t.Helper()
	bkp, err := NewKV(snapPath)
	if err != nil {
		t.Fatalf("reopen backup %s: %v", snapPath, err)
	}
	defer func() {
		if err := bkp.Close(); err != nil {
			t.Errorf("close backup %s: %v", snapPath, err)
		}
	}()

	if got := bkp.LastIdx(); got != wantIdx {
		t.Fatalf("backup LastIdx = %d, want %d", got, wantIdx)
	}
	if got := bkp.LastTerm(); got != wantTerm {
		t.Fatalf("backup LastTerm = %d, want %d", got, wantTerm)
	}
	if got := bkp.List(); !reflect.DeepEqual(got, wantData) {
		t.Fatalf("backup List = %v, want %v", got, wantData)
	}
	if err := bkp.view(func(tx *bolt.Tx) error {
		_, err := readMeta(tx)
		return err
	}); err != nil {
		t.Fatalf("backup readMeta failed: %v", err)
	}
}
