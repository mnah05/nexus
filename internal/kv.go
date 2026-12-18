// Package internal implements the Nexus KV service, WAL, snapshots, HTTP API,
// metrics, and offline migration helpers. It does not implement Raft consensus
// itself (see internal/raft).
package internal

import (
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"time"

	"mnah/nexus/internal/raft"
)

// DefaultSnapshotInterval is how often the periodic snapshot runs (5 min).
const DefaultSnapshotInterval = 5 * time.Minute

// KV is the key-value service: every mutation is persisted to the
// write-ahead log before being applied to the in-memory store.
// Periodically (default 5 min) the store is snapshotted to disk and
// the log is cleared, keeping both bounded.
type KV struct {
	// Serialize worker replacement and shutdown across wg.Wait. The worker
	// needs mu and snapMu to finish a snapshot, so neither can guard the wait.
	workerMu          sync.Mutex
	mu                sync.Mutex // serializes mutations and protects closed state
	snapMu            sync.Mutex // serializes background snapshot executions
	store             *Store[string]
	wal               *WAL
	snapPath          string
	interval          time.Duration
	stop              chan struct{}
	wg                sync.WaitGroup
	closed            bool
	lastIdx, lastTerm uint64
	beforeMutation    func() error
}

// NewKV recovers local state. Start snapshots with SetTiming after Raft validation.
func NewKV(walPath string) (*KV, error) {
	wal, err := OpenWAL(walPath)
	if err != nil {
		return nil, err
	}
	kv := &KV{
		store:    NewStore[string](),
		wal:      wal,
		snapPath: walPath + ".snap",
	}
	if err := kv.recover(); err != nil {
		_ = wal.Close()
		return nil, err
	}

	return kv, nil
}

func (kv *KV) recover() error {
	snap, err := LoadSnapshot[string](kv.snapPath)
	if err != nil {
		return fmt.Errorf("kv: load snapshot: %w", err)
	}
	if (snap.LastIdx == 0) != (snap.LastTerm == 0) || (snap.LastIdx == 0 && len(snap.Entries) > 0) {
		return fmt.Errorf("kv: invalid snapshot watermark, use offline migration for legacy data")
	}
	for k, v := range snap.Entries {
		kv.store.Set(k, v)
	}
	kv.lastIdx, kv.lastTerm = snap.LastIdx, snap.LastTerm
	entries, err := kv.wal.ReadAll()
	if err != nil {
		return fmt.Errorf("kv: read wal: %w", err)
	}
	var prev uint64
	for _, e := range entries {
		if !e.valid() || e.Term < prev {
			return fmt.Errorf("kv: invalid record %d, use offline migration for legacy data", e.Idx)
		}
		prev = e.Term
		if e.Idx <= snap.LastIdx {
			if e.Term > snap.LastTerm || (e.Idx == snap.LastIdx && e.Term != snap.LastTerm) {
				return fmt.Errorf("kv: WAL disagrees with snapshot at %d", e.Idx)
			}
			continue
		}
		if e.Idx != kv.lastIdx+1 || e.Term < kv.lastTerm {
			return fmt.Errorf("kv: inconsistent WAL at %d", e.Idx)
		}
		kv.apply(e)
	}
	kv.wal.SetNextIdx(kv.lastIdx + 1)
	return nil
}

func (kv *KV) apply(e WALEntry) {
	switch e.Op {
	case OpSet:
		kv.store.Set(e.Key, e.Val)
	case OpDel:
		kv.store.Del(e.Key)
	}
	kv.lastIdx, kv.lastTerm = e.Idx, e.Term
}

// Get reads straight from the in-memory store (reads never touch the WAL).
func (kv *KV) Get(key string) (string, bool) {
	return kv.store.Get(key)
}

// List returns a point-in-time snapshot of the whole store.
func (kv *KV) List() map[string]string {
	return kv.store.Snapshot()
}

// ApplyRaft publishes one committed command after its WAL record is durable.
func (kv *KV) ApplyRaft(op string, idx, term uint64, key, val string) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.closed {
		return ErrClosed
	}
	e := WALEntry{Idx: idx, Term: term, Op: OpType(op), Key: key, Val: val}
	if !e.valid() || idx != kv.lastIdx+1 || term < kv.lastTerm {
		return fmt.Errorf("kv: invalid application %s at (%d,%d)", op, idx, term)
	}
	if err := kv.wal.AppendAt(idx, e.Op, term, key, val); err != nil {
		return err
	}
	if kv.beforeMutation != nil {
		if err := kv.beforeMutation(); err != nil {
			return err
		}
	}
	kv.apply(e)
	return nil
}

// LastIdx returns the highest WAL index applied to the KV store.
func (kv *KV) LastIdx() uint64 { kv.mu.Lock(); defer kv.mu.Unlock(); return kv.lastIdx }

// LastTerm returns the Raft term of the last entry applied to the KV store.
func (kv *KV) LastTerm() uint64 { kv.mu.Lock(); defer kv.mu.Unlock(); return kv.lastTerm }

// Snapshot persists the store to disk without blocking concurrent writes.
// kv.mu is only held briefly to copy the in-memory map and capture the WAL watermark.
// The JSON serialization, disk file write, and WAL compaction proceed concurrently with ApplyRaft.
func (kv *KV) Snapshot() error {
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	// 1. Briefly hold kv.mu to capture in-memory store snapshot and WAL watermark
	kv.mu.Lock()
	if kv.closed {
		kv.mu.Unlock()
		return ErrClosed
	}
	entries := kv.store.Snapshot()
	watermark, term := kv.lastIdx, kv.lastTerm
	kv.mu.Unlock()

	// 2. Perform disk I/O and JSON serialization WITHOUT holding kv.mu!
	// Mutations (ApplyRaft) continue concurrently without delay.
	snap := Snapshot[string]{
		LastIdx: watermark, LastTerm: term,
		Entries: entries,
	}
	if err := SaveSnapshot(kv.snapPath, snap); err != nil {
		return fmt.Errorf("kv: save snapshot: %w", err)
	}

	// 3. Compact the WAL up to watermark, preserving any writes that occurred during snapshot
	if err := kv.wal.TruncateBefore(watermark); err != nil {
		return fmt.Errorf("kv: truncate wal: %w", err)
	}

	slog.Info("snapshot complete", "keys", len(entries), "last_idx", watermark)
	return nil
}

// SetTiming re-configures the snapshot interval. Passing 0 disables
// automatic snapshots; a negative interval is rejected.
func (kv *KV) SetTiming(d time.Duration) error {
	if d < 0 {
		return fmt.Errorf("kv: interval must be >= 0")
	}

	kv.workerMu.Lock()
	defer kv.workerMu.Unlock()

	kv.mu.Lock()
	if kv.closed {
		kv.mu.Unlock()
		return ErrClosed
	}
	kv.interval = d
	if kv.stop != nil {
		close(kv.stop)
		kv.stop = nil
	}
	kv.mu.Unlock()

	// Wait for any previous snapshooter loop to finish
	kv.wg.Wait()

	if d > 0 {
		kv.mu.Lock()
		kv.startSnapshooterLocked()
		kv.mu.Unlock()
	}
	return nil
}

// Interval returns the current snapshot interval.
func (kv *KV) Interval() time.Duration {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.interval
}

// Closed reports whether the KV service has been closed.
func (kv *KV) Closed() bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.closed
}

// KeyCount returns the current number of keys in the in-memory store.
func (kv *KV) KeyCount() int {
	return kv.store.Len()
}

// NextIdx returns the index that the next mutation will receive.
func (kv *KV) NextIdx() uint64 {
	return kv.LastIdx() + 1
}

// Close gracefully stops the snapshot worker, waits for any in-flight snapshot,
// marks the service closed, and closes the WAL file cleanly.
func (kv *KV) Close() error {
	kv.workerMu.Lock()
	defer kv.workerMu.Unlock()

	kv.mu.Lock()
	if kv.closed {
		kv.mu.Unlock()
		return nil
	}
	if kv.stop != nil {
		close(kv.stop)
		kv.stop = nil
	}
	kv.mu.Unlock()

	// Wait for snapshooter loop to exit
	kv.wg.Wait()

	// Wait for any running snapshot disk write to complete
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.closed = true

	if err := kv.wal.Close(); err != nil {
		return fmt.Errorf("kv: close wal: %w", err)
	}
	slog.Info("kv closed cleanly")
	return nil
}

func (kv *KV) startSnapshooterLocked() {
	kv.stop = make(chan struct{})
	stop := kv.stop
	interval := kv.interval
	kv.wg.Add(1)

	go func() {
		defer kv.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				if err := kv.Snapshot(); err != nil {
					slog.Error("kv: snapshot failed", "error", err)
				}
			case <-stop:
				return
			}
		}
	}()
}

// ValidateHistory runs before serving. Later commands can mask an earlier
// corrupt value, so compare each retained record as well as the snapshot.
func (kv *KV) ValidateHistory(prefix []raft.WALEntry) error {
	snap, err := LoadSnapshot[string](kv.snapPath)
	if err != nil {
		return err
	}
	if snap.LastIdx > uint64(len(prefix)) || (snap.LastIdx > 0 && prefix[snap.LastIdx-1].Term != snap.LastTerm) ||
		!maps.Equal(raft.StateAt(prefix[:snap.LastIdx]), snap.Entries) {
		return fmt.Errorf("kv: snapshot at (%d,%d) conflicts with Raft", snap.LastIdx, snap.LastTerm)
	}
	records, err := kv.wal.ReadAll()
	if err != nil {
		return err
	}
	for _, e := range records {
		if e.Idx > uint64(len(prefix)) || !e.matches(prefix[e.Idx-1]) {
			return fmt.Errorf("kv: WAL record at (%d,%d) conflicts with Raft", e.Idx, e.Term)
		}
	}
	return nil
}

func (e WALEntry) matches(r raft.WALEntry) bool {
	return e.Idx == r.Idx && e.Term == r.Term && string(e.Op) == string(r.Op) && e.Key == r.Key && e.Val == r.Val
}
