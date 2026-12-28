// Package internal implements the Nexus KV service, durable bbolt storage,
// backups, HTTP API, metrics, and offline migration helpers. Consensus is
// delegated to internal/consensus (HashiCorp Raft).
package internal

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/consensus"
)

// DefaultSnapshotInterval is how often the periodic backup snapshot runs (5 min).
const DefaultSnapshotInterval = 5 * time.Minute

// ErrClosed is returned when an operation is attempted on a closed KV service.
var ErrClosed = errors.New("kv: closed")

// KV is the key-value service backed by a durable bbolt database.
// Every committed command mutation and its applied index/term watermark are
// persisted atomically in a single bbolt write transaction. Reads and Raft
// snapshots run directly against bbolt MVCC read transactions without
// maintaining an in-memory cache.
type KV struct {
	// workerMu serializes backup timer lifecycle and shutdown across wg.Wait.
	// snapMu serializes manual/periodic backup executions and waits on Close.
	// dbMu coordinates concurrent MVCC transactions (RLock) with full database
	// replacement in RestoreSnapshot and shutdown in Close (Lock).
	workerMu sync.Mutex
	snapMu   sync.Mutex
	dbMu     sync.RWMutex
	snapWG   sync.WaitGroup

	db       *bolt.DB
	path     string
	snapPath string
	interval time.Duration
	stop     chan struct{}
	wg       sync.WaitGroup
	closed   atomic.Bool
	fatalErr atomic.Pointer[error]

	beforeMutation func() error
	afterMutation  func() error
	beforeCommit   func() error
}

// NewKV opens or creates the bbolt database at path and validates its metadata.
// Start periodic backups with SetTiming after consensus initialization.
func NewKV(path string) (*KV, error) {
	db, _, err := openDatabase(path)
	if err != nil {
		return nil, err
	}
	return &KV{
		db:       db,
		path:     path,
		snapPath: path + ".snap",
	}, nil
}

// NewKVForRecovery replaces any existing database file at path with a fresh
// empty schema-v2 bbolt database so HashiCorp Raft can rebuild state from its
// snapshot store and committed log replay on startup.
func NewKVForRecovery(path string) (*KV, error) {
	if err := installEmptyDatabase(path); err != nil {
		return nil, err
	}
	return NewKV(path)
}

// MarkUnavailable records a fatal storage error and causes subsequent reads,
// mutations, and snapshots to fail closed.
func (kv *KV) MarkUnavailable(err error) {
	if err == nil {
		return
	}
	kv.fatalErr.CompareAndSwap(nil, &err)
}

// Failure returns the fatal storage error recorded on this KV store, if any.
func (kv *KV) Failure() error {
	if p := kv.fatalErr.Load(); p != nil {
		return *p
	}
	return nil
}

func (kv *KV) checkAvailable() error {
	if kv.closed.Load() {
		return ErrClosed
	}
	if err := kv.Failure(); err != nil {
		return err
	}
	return nil
}

func (kv *KV) view(fn func(tx *bolt.Tx) error) error {
	kv.dbMu.RLock()
	defer kv.dbMu.RUnlock()
	if err := kv.checkAvailable(); err != nil {
		return err
	}
	if kv.db == nil {
		return ErrClosed
	}
	err := kv.db.View(fn)
	if errors.Is(err, bolt.ErrDatabaseNotOpen) {
		return ErrClosed
	}
	return err
}

func (kv *KV) update(fn func(tx *bolt.Tx) error) error {
	kv.dbMu.RLock()
	defer kv.dbMu.RUnlock()
	if err := kv.checkAvailable(); err != nil {
		return err
	}
	if kv.db == nil {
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

// LastApplied returns the highest Raft command index and term applied to the KV store.
func (kv *KV) LastApplied() (index, term uint64) {
	meta, err := kv.readWatermark()
	if err != nil {
		if !errors.Is(err, ErrClosed) {
			slog.Error("kv: read last applied failed", "error", err)
		}
		return 0, 0
	}
	return meta.lastIdx, meta.lastTerm
}

// LastIdx returns the highest Raft command index applied to the KV store.
func (kv *KV) LastIdx() uint64 {
	idx, _ := kv.LastApplied()
	return idx
}

// LastTerm returns the Raft term of the last command applied to the KV store.
func (kv *KV) LastTerm() uint64 {
	_, term := kv.LastApplied()
	return term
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

// --- Committed command application (consensus.Store) ---

// ApplyCommand persists one committed Raft command in a single bbolt Update
// transaction, validating operation, key/value bounds, strictly increasing
// (possibly nonconsecutive) command index, and non-decreasing term. Data and
// metadata are updated atomically.
func (kv *KV) ApplyCommand(op string, idx, term uint64, key, val string) error {
	return kv.update(func(tx *bolt.Tx) error {
		meta, err := readMeta(tx)
		if err != nil {
			return err
		}
		if !validCommand(op, idx, term, key, val) || idx <= meta.lastIdx || term < meta.lastTerm {
			return fmt.Errorf("kv: invalid command application %s at (%d,%d) after (%d,%d)", op, idx, term, meta.lastIdx, meta.lastTerm)
		}
		if kv.beforeMutation != nil {
			if err := kv.beforeMutation(); err != nil {
				return err
			}
		}
		data := tx.Bucket(dataBucket)
		switch op {
		case consensus.OpSet:
			if err := data.Put([]byte(key), []byte(val)); err != nil {
				return err
			}
		case consensus.OpDel:
			if err := data.Delete([]byte(key)); err != nil {
				return err
			}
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

// --- Raft FSM snapshot and restore (consensus.Store) ---

type boltSnapshotHandle struct {
	tx      *bolt.Tx
	kv      *KV
	relOnce sync.Once
}

func (h *boltSnapshotHandle) WriteTo(w io.Writer) (int64, error) {
	return h.tx.WriteTo(w)
}

func (h *boltSnapshotHandle) Release() {
	h.relOnce.Do(func() {
		_ = h.tx.Rollback()
		h.kv.snapWG.Done()
	})
}

// OpenSnapshot starts a consistent read-only bbolt transaction that allows
// concurrent ApplyCommand writes to proceed via MVCC while Persist streams
// the snapshot bytes. Callers must invoke Release on the returned handle.
func (kv *KV) OpenSnapshot() (consensus.SnapshotHandle, error) {
	kv.dbMu.RLock()
	if err := kv.checkAvailable(); err != nil {
		kv.dbMu.RUnlock()
		return nil, err
	}
	if kv.db == nil {
		kv.dbMu.RUnlock()
		return nil, ErrClosed
	}
	tx, err := kv.db.Begin(false)
	if err != nil {
		kv.dbMu.RUnlock()
		if errors.Is(err, bolt.ErrDatabaseNotOpen) {
			return nil, ErrClosed
		}
		return nil, err
	}
	kv.snapWG.Add(1)
	kv.dbMu.RUnlock()
	return &boltSnapshotHandle{tx: tx, kv: kv}, nil
}

// RestoreSnapshot streams a Raft snapshot into a private temp file, verifies
// its schema and metadata, waits for any in-flight snapshot readers, and
// atomically replaces the live bbolt database file.
func (kv *KV) RestoreSnapshot(r io.Reader) error {
	if err := kv.checkAvailable(); err != nil {
		return err
	}

	tmpPath, _, err := writeTempSnapshotFile(kv.path, r)
	if err != nil {
		return err
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	kv.dbMu.Lock()
	defer kv.dbMu.Unlock()

	if err := kv.checkAvailable(); err != nil {
		return err
	}

	// Wait for any open FSM snapshot read transactions to release before closing db.
	kv.snapWG.Wait()

	if kv.db != nil {
		if err := kv.db.Close(); err != nil {
			kv.db = nil
			kv.MarkUnavailable(err)
			return fmt.Errorf("kv: close database before restore: %w", err)
		}
		kv.db = nil
	}

	if err := os.Rename(tmpPath, kv.path); err != nil {
		kv.MarkUnavailable(err)
		return fmt.Errorf("kv: replace database from snapshot: %w", err)
	}
	cleanup = false
	if err := syncParent(kv.path); err != nil {
		kv.MarkUnavailable(err)
		return err
	}

	db, _, err := openDatabase(kv.path)
	if err != nil {
		kv.MarkUnavailable(err)
		return fmt.Errorf("kv: reopen restored database: %w", err)
	}
	kv.db = db
	return nil
}

// --- Manual / periodic backups ---

// Snapshot writes a consistent online backup of the bbolt database to snapPath.
// Snapshots are serialized by snapMu.
func (kv *KV) Snapshot() error {
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	kv.dbMu.RLock()
	defer kv.dbMu.RUnlock()

	if err := kv.checkAvailable(); err != nil {
		return err
	}
	if kv.db == nil {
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

// SetTiming re-configures the backup snapshot interval. Passing 0 disables
// automatic backups; a negative interval is rejected.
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

// Interval returns the current backup snapshot interval.
func (kv *KV) Interval() time.Duration {
	kv.workerMu.Lock()
	defer kv.workerMu.Unlock()
	return kv.interval
}

// Closed reports whether the KV service has been closed.
func (kv *KV) Closed() bool {
	return kv.closed.Load()
}

// Close gracefully stops the backup worker, waits for any in-flight backup or
// FSM snapshot transaction, marks the service closed, and closes bbolt.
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

	// Wait for any running backup (manual or background) to complete.
	kv.snapMu.Lock()
	defer kv.snapMu.Unlock()

	// Ensure no new OpenSnapshot can begin, then wait for active ones.
	kv.dbMu.Lock()
	defer kv.dbMu.Unlock()

	kv.snapWG.Wait()

	if kv.db != nil {
		if err := kv.db.Close(); err != nil {
			kv.db = nil
			return fmt.Errorf("kv: close database: %w", err)
		}
		kv.db = nil
	}
	slog.Info("kv closed cleanly")
	return nil
}
