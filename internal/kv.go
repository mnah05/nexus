// Package internal implements the Nexus KV service, durable bbolt storage,
// backups, HTTP API, metrics, and offline migration helpers. It does not
// implement Raft consensus itself (see internal/raft).
package internal

import (
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

// DefaultSnapshotInterval is how often the periodic snapshot runs (5 min).
const DefaultSnapshotInterval = 5 * time.Minute

// ErrClosed is returned when an operation is attempted on a closed KV service.
var ErrClosed = errors.New("kv: closed")

// KV is the key-value service backed by a durable bbolt database.
// Every mutation is committed in a single bbolt write transaction before
// returning. Reads and watermarks run directly against bbolt MVCC read
// transactions without maintaining an in-memory cache.
type KV struct {
	// workerMu serializes timing lifecycle and shutdown across wg.Wait.
	// snapMu serializes snapshot executions and waits for completion on Close.
	workerMu       sync.Mutex
	snapMu         sync.Mutex
	db             *bolt.DB
	snapPath       string
	interval       time.Duration
	stop           chan struct{}
	wg             sync.WaitGroup
	closed         atomic.Bool
	beforeMutation func() error
	afterMutation  func() error
	beforeCommit   func() error
}

// NewKV opens or creates the bbolt database at path and validates its metadata.
// Start periodic backups with SetTiming after Raft validation.
func NewKV(path string) (*KV, error) {
	db, _, err := openDatabase(path)
	if err != nil {
		return nil, err
	}
	return &KV{
		db:       db,
		snapPath: path + ".snap",
	}, nil
}

func (kv *KV) view(fn func(tx *bolt.Tx) error) error {
	if kv.closed.Load() {
		return ErrClosed
	}
	err := kv.db.View(fn)
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return ErrClosed
	}
	return err
}

func (kv *KV) update(fn func(tx *bolt.Tx) error) error {
	if kv.closed.Load() {
		return ErrClosed
	}
	err := kv.db.Update(fn)
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return ErrClosed
	}
	return err
}

// --- Reads ---

func (kv *KV) readWatermark() (dbMeta, error) {
	var meta dbMeta
	err := kv.view(func(tx *bolt.Tx) error {
		var rerr error
		meta, rerr = readMeta(tx)
		return rerr
	})
	return meta, err
}

func (kv *KV) get(key string) (string, bool, error) {
	var val string
	var found bool
	err := kv.view(func(tx *bolt.Tx) error {
		b := tx.Bucket(dataBucket)
		if b == nil {
			return errors.New("kv: missing data bucket")
		}
		raw := b.Get([]byte(key))
		if raw == nil {
			return nil
		}
		found = true
		val = string(raw)
		return nil
	})
	if err != nil {
		return "", false, err
	}
	return val, found, nil
}

// Get reads the value for key directly from a bbolt read transaction.
func (kv *KV) Get(key string) (string, bool) {
	val, ok, err := kv.get(key)
	if err != nil {
		slog.Error("kv: get failed", "key", key, "error", err)
		return "", false
	}
	return val, ok
}

func (kv *KV) list() (map[string]string, error) {
	out := make(map[string]string)
	err := kv.view(func(tx *bolt.Tx) error {
		b := tx.Bucket(dataBucket)
		if b == nil {
			return errors.New("kv: missing data bucket")
		}
		c := b.Cursor()
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if v == nil {
				return errors.New("kv: unexpected nested bucket in data bucket")
			}
			out[string(k)] = string(v)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// List returns a point-in-time snapshot of the whole store.
func (kv *KV) List() map[string]string {
	out, err := kv.list()
	if err != nil {
		slog.Error("kv: list failed", "error", err)
		return map[string]string{}
	}
	return out
}

func (kv *KV) stats() (count int, index uint64, err error) {
	err = kv.view(func(tx *bolt.Tx) error {
		meta, err := readMeta(tx)
		if err != nil {
			return err
		}
		b := tx.Bucket(dataBucket)
		if b == nil {
			return errors.New("kv: missing data bucket")
		}
		count = b.Stats().KeyN
		index = meta.lastIdx
		return nil
	})
	if err != nil {
		return 0, 0, err
	}
	return count, index, nil
}

// LastIdx returns the highest Raft index applied to the KV store.
func (kv *KV) LastIdx() uint64 {
	meta, err := kv.readWatermark()
	if err != nil {
		if !errors.Is(err, ErrClosed) {
			slog.Error("kv: read last index failed", "error", err)
		}
		return 0
	}
	return meta.lastIdx
}

// LastTerm returns the Raft term of the last entry applied to the KV store.
func (kv *KV) LastTerm() uint64 {
	meta, err := kv.readWatermark()
	if err != nil {
		if !errors.Is(err, ErrClosed) {
			slog.Error("kv: read last term failed", "error", err)
		}
		return 0
	}
	return meta.lastTerm
}

// KeyCount returns the current number of keys in the database.
func (kv *KV) KeyCount() int {
	count, _, err := kv.stats()
	if err != nil {
		slog.Error("kv: key count failed", "error", err)
		return 0
	}
	return count
}

// NextIdx returns the index that the next mutation will receive.
func (kv *KV) NextIdx() uint64 {
	return kv.LastIdx() + 1
}

// --- Mutations and startup validation ---

// ApplyRaft publishes one committed command in a single bbolt Update
// transaction, validating operation and sequence and updating both data and
// metadata atomically.
func (kv *KV) ApplyRaft(op string, idx, term uint64, key, val string) error {
	raftOp := raft.OpType(op)
	return kv.update(func(tx *bolt.Tx) error {
		meta, err := readMeta(tx)
		if err != nil {
			return err
		}
		if !validEntry(raftOp, idx, term, key, val) || idx != meta.lastIdx+1 || term < meta.lastTerm {
			return fmt.Errorf("kv: invalid application %s at (%d,%d)", op, idx, term)
		}
		if kv.beforeMutation != nil {
			if err := kv.beforeMutation(); err != nil {
				return err
			}
		}
		data := tx.Bucket(dataBucket)
		switch raftOp {
		case raft.OpSet:
			if err := data.Put([]byte(key), []byte(val)); err != nil {
				return err
			}
		case raft.OpDel:
			if err := data.Delete([]byte(key)); err != nil {
				return err
			}
		case raft.OpNoop:
		}
		if kv.afterMutation != nil {
			if err := kv.afterMutation(); err != nil {
				return err
			}
		}
		nextMeta := dbMeta{
			schema:   dbSchemaVersion,
			lastIdx:  idx,
			lastTerm: term,
			hash:     hashEntry(meta.hash, raftOp, idx, term, key, val),
		}
		if err := writeMeta(tx, nextMeta); err != nil {
			return err
		}
		if kv.beforeCommit != nil {
			if err := kv.beforeCommit(); err != nil {
				return err
			}
		}
		return nil
	})
}

// ValidateHistory runs before serving. It validates the applied Raft prefix,
// verifies the incremental SHA-256 history digest stored in metadata, and
// compares raft.StateAt(prefix[:lastIdx]) against the data bucket exactly.
func (kv *KV) ValidateHistory(prefix []raft.Entry) error {
	return kv.view(func(tx *bolt.Tx) error {
		meta, err := readMeta(tx)
		if err != nil {
			return err
		}
		if meta.lastIdx > uint64(len(prefix)) {
			return fmt.Errorf("kv: database index %d exceeds Raft prefix length %d", meta.lastIdx, len(prefix))
		}
		applied := prefix[:meta.lastIdx]
		lastIdx, lastTerm, expectedHash, err := validateAndHashPrefix(applied)
		if err != nil {
			return err
		}
		if lastIdx != meta.lastIdx || lastTerm != meta.lastTerm {
			return fmt.Errorf("kv: database watermark (%d,%d) conflicts with Raft (%d,%d)", meta.lastIdx, meta.lastTerm, lastIdx, lastTerm)
		}
		if expectedHash != meta.hash {
			return fmt.Errorf("kv: database history digest conflicts with Raft at index %d", meta.lastIdx)
		}
		return compareStateExact(tx.Bucket(dataBucket), raft.StateAt(applied))
	})
}

// --- Snapshots and lifecycle ---

// Snapshot writes a consistent online backup of the bbolt database to snapPath.
// Snapshots are serialized by snapMu.
func (kv *KV) Snapshot() error {
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	if kv.closed.Load() {
		return ErrClosed
	}

	lastIdx, err := saveDatabaseBackup(kv.db, kv.snapPath)
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return ErrClosed
	}
	if err != nil {
		return fmt.Errorf("kv: save snapshot: %w", err)
	}
	slog.Info("snapshot complete", "last_idx", lastIdx)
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

	if kv.closed.Load() {
		return ErrClosed
	}
	kv.interval = d
	if kv.stop != nil {
		close(kv.stop)
		kv.stop = nil
	}
	kv.wg.Wait()

	if d > 0 {
		stop := make(chan struct{})
		kv.stop = stop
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
	return nil
}

// Interval returns the current snapshot interval.
func (kv *KV) Interval() time.Duration {
	kv.workerMu.Lock()
	defer kv.workerMu.Unlock()
	return kv.interval
}

// Closed reports whether the KV service has been closed.
func (kv *KV) Closed() bool {
	return kv.closed.Load()
}

// Close gracefully stops the snapshot worker, waits for any in-flight backup,
// marks the service closed, and closes the bbolt database (draining active
// transactions natively).
func (kv *KV) Close() error {
	kv.workerMu.Lock()
	defer kv.workerMu.Unlock()

	if kv.closed.Swap(true) {
		return nil
	}
	if kv.stop != nil {
		close(kv.stop)
		kv.stop = nil
	}

	// Wait for snapshooter loop to exit.
	kv.wg.Wait()

	// Wait for any running snapshot (manual or background) to complete.
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	if err := kv.db.Close(); err != nil {
		return fmt.Errorf("kv: close database: %w", err)
	}
	slog.Info("kv closed cleanly")
	return nil
}
