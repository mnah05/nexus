package internal

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

const (
	dbSchemaVersion uint64 = 1
	dbFileMode             = 0600
	dbLockTimeout          = time.Second
)

var (
	dataBucket = []byte("data")
	metaBucket = []byte("metadata")

	metaSchemaKey      = []byte("schema_version")
	metaLastIdxKey     = []byte("last_applied_index")
	metaLastTermKey    = []byte("last_applied_term")
	metaHistoryHashKey = []byte("history_hash")

	emptyHistoryHash = sha256.Sum256(nil)
)

type dbMeta struct {
	schema   uint64
	lastIdx  uint64
	lastTerm uint64
	hash     [sha256.Size]byte
}

// --- Entry validation and history hashing ---

func validEntry(op raft.OpType, idx, term uint64, key, val string) bool {
	if idx == 0 || term == 0 {
		return false
	}
	switch op {
	case raft.OpNoop:
		return key == "" && val == ""
	case raft.OpSet:
		return key != ""
	case raft.OpDel:
		return key != "" && val == ""
	}
	return false
}

func hashEntry(prev [sha256.Size]byte, op raft.OpType, idx, term uint64, key, val string) [sha256.Size]byte {
	h := sha256.New()
	h.Write(prev[:])
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], idx)
	h.Write(buf[:])
	binary.BigEndian.PutUint64(buf[:], term)
	h.Write(buf[:])
	writeFramedString(h, string(op))
	writeFramedString(h, key)
	writeFramedString(h, val)
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func writeFramedString(w io.Writer, s string) {
	var lenBuf [8]byte
	binary.BigEndian.PutUint64(lenBuf[:], uint64(len(s)))
	_, _ = w.Write(lenBuf[:])
	_, _ = w.Write([]byte(s))
}

func validateAndHashPrefix(applied []raft.Entry) (lastIdx, lastTerm uint64, hash [sha256.Size]byte, err error) {
	hash = emptyHistoryHash
	for i, e := range applied {
		expectedIdx := uint64(i + 1)
		if !validEntry(e.Op, e.Idx, e.Term, e.Key, e.Val) {
			return 0, 0, [sha256.Size]byte{}, fmt.Errorf("kv: invalid applied entry %s at (%d,%d)", e.Op, e.Idx, e.Term)
		}
		if e.Idx != expectedIdx {
			return 0, 0, [sha256.Size]byte{}, fmt.Errorf("kv: non-contiguous applied entry index %d, want %d", e.Idx, expectedIdx)
		}
		if e.Term < lastTerm {
			return 0, 0, [sha256.Size]byte{}, fmt.Errorf("kv: regressing applied entry term %d < %d at index %d", e.Term, lastTerm, e.Idx)
		}
		lastIdx = e.Idx
		lastTerm = e.Term
		hash = hashEntry(hash, e.Op, e.Idx, e.Term, e.Key, e.Val)
	}
	return lastIdx, lastTerm, hash, nil
}

// --- Metadata persistence ---

func readMeta(tx *bolt.Tx) (dbMeta, error) {
	data := tx.Bucket(dataBucket)
	if data == nil {
		return dbMeta{}, errors.New("kv: missing data bucket")
	}
	metaB := tx.Bucket(metaBucket)
	if metaB == nil {
		return dbMeta{}, errors.New("kv: missing metadata bucket")
	}

	schema, err := readUint64Meta(metaB, metaSchemaKey)
	if err != nil {
		return dbMeta{}, err
	}
	if schema != dbSchemaVersion {
		return dbMeta{}, fmt.Errorf("kv: unsupported database schema version %d", schema)
	}

	lastIdx, err := readUint64Meta(metaB, metaLastIdxKey)
	if err != nil {
		return dbMeta{}, err
	}
	lastTerm, err := readUint64Meta(metaB, metaLastTermKey)
	if err != nil {
		return dbMeta{}, err
	}

	rawHash := metaB.Get(metaHistoryHashKey)
	if len(rawHash) != sha256.Size {
		return dbMeta{}, fmt.Errorf("kv: invalid metadata %q length %d", metaHistoryHashKey, len(rawHash))
	}
	var hash [sha256.Size]byte
	copy(hash[:], rawHash)

	count := 0
	c := metaB.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		count++
	}
	if count != 4 {
		return dbMeta{}, fmt.Errorf("kv: unexpected metadata key count %d", count)
	}

	if (lastIdx == 0) != (lastTerm == 0) {
		return dbMeta{}, fmt.Errorf("kv: inconsistent watermark (%d,%d)", lastIdx, lastTerm)
	}
	if lastIdx == 0 {
		if hash != emptyHistoryHash {
			return dbMeta{}, errors.New("kv: non-empty history digest at index 0")
		}
		if k, _ := data.Cursor().First(); k != nil {
			return dbMeta{}, errors.New("kv: non-empty data bucket at index 0")
		}
	}

	return dbMeta{
		schema:   schema,
		lastIdx:  lastIdx,
		lastTerm: lastTerm,
		hash:     hash,
	}, nil
}

func readUint64Meta(b *bolt.Bucket, key []byte) (uint64, error) {
	raw := b.Get(key)
	if len(raw) != 8 {
		return 0, fmt.Errorf("kv: invalid metadata %q length %d", key, len(raw))
	}
	return binary.BigEndian.Uint64(raw), nil
}

func putUint64Meta(b *bolt.Bucket, key []byte, v uint64) error {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	return b.Put(key, buf[:])
}

func writeMeta(tx *bolt.Tx, m dbMeta) error {
	metaB := tx.Bucket(metaBucket)
	if metaB == nil {
		return errors.New("kv: missing metadata bucket")
	}
	if err := putUint64Meta(metaB, metaSchemaKey, m.schema); err != nil {
		return err
	}
	if err := putUint64Meta(metaB, metaLastIdxKey, m.lastIdx); err != nil {
		return err
	}
	if err := putUint64Meta(metaB, metaLastTermKey, m.lastTerm); err != nil {
		return err
	}
	return metaB.Put(metaHistoryHashKey, m.hash[:])
}

// --- Database lifecycle (install, verify, open) ---

// InstallDatabase creates a new, verified bbolt database at path populated from
// the validated applied Raft prefix. It refuses to overwrite an existing file.
// The database is written to a same-directory 0600 temp file, synced, closed,
// reopened read-only for verification, published via hardlink, and directory-synced.
func InstallDatabase(path string, applied []raft.Entry) error {
	if _, err := os.Lstat(path); err == nil {
		return fmt.Errorf("kv: database already exists at %s: %w", path, os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("kv: stat database path: %w", err)
	}

	lastIdx, lastTerm, hash, err := validateAndHashPrefix(applied)
	if err != nil {
		return err
	}
	meta := dbMeta{schema: dbSchemaVersion, lastIdx: lastIdx, lastTerm: lastTerm, hash: hash}

	tmpPath, err := writeTempDatabase(path, applied, meta)
	if err != nil {
		return err
	}
	defer os.Remove(tmpPath)

	// Reopen read-only to verify persisted metadata and state before publishing.
	verifyDB, err := bolt.Open(tmpPath, dbFileMode, &bolt.Options{Timeout: dbLockTimeout, ReadOnly: true})
	if err != nil {
		return fmt.Errorf("kv: reopen temp database for verify: %w", err)
	}
	expectedState := raft.StateAt(applied)
	verifyErr := verifyDB.View(func(tx *bolt.Tx) error {
		got, err := readMeta(tx)
		if err != nil {
			return err
		}
		if got.lastIdx != meta.lastIdx || got.lastTerm != meta.lastTerm || got.hash != meta.hash {
			return errors.New("kv: verified metadata mismatch")
		}
		return compareStateExact(tx.Bucket(dataBucket), expectedState)
	})
	if closeErr := verifyDB.Close(); verifyErr == nil {
		verifyErr = closeErr
	}
	if verifyErr != nil {
		return fmt.Errorf("kv: verify temp database: %w", verifyErr)
	}

	if err := os.Link(tmpPath, path); err != nil {
		return fmt.Errorf("kv: publish database: %w", err)
	}
	return syncParent(path)
}

func writeTempDatabase(path string, applied []raft.Entry, meta dbMeta) (string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	cleanup := func(err error) (string, error) {
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Chmod(dbFileMode); err != nil {
		_ = tmp.Close()
		return cleanup(err)
	}
	if err := tmp.Close(); err != nil {
		return cleanup(err)
	}

	db, err := bolt.Open(tmpPath, dbFileMode, &bolt.Options{Timeout: dbLockTimeout})
	if err != nil {
		return cleanup(fmt.Errorf("kv: open temp database: %w", err))
	}
	err = db.Update(func(tx *bolt.Tx) error {
		data, err := tx.CreateBucket(dataBucket)
		if err != nil {
			return err
		}
		if _, err := tx.CreateBucket(metaBucket); err != nil {
			return err
		}
		if err := applyEntries(data, applied); err != nil {
			return err
		}
		return writeMeta(tx, meta)
	})
	if err != nil {
		_ = db.Close()
		return cleanup(fmt.Errorf("kv: populate temp database: %w", err))
	}
	if err := db.Sync(); err != nil {
		_ = db.Close()
		return cleanup(fmt.Errorf("kv: sync temp database: %w", err))
	}
	if err := db.Close(); err != nil {
		return cleanup(fmt.Errorf("kv: close temp database: %w", err))
	}
	return tmpPath, nil
}

func applyEntries(data *bolt.Bucket, applied []raft.Entry) error {
	for _, e := range applied {
		switch e.Op {
		case raft.OpSet:
			if err := data.Put([]byte(e.Key), []byte(e.Val)); err != nil {
				return err
			}
		case raft.OpDel:
			if err := data.Delete([]byte(e.Key)); err != nil {
				return err
			}
		case raft.OpNoop:
		}
	}
	return nil
}

func compareStateExact(b *bolt.Bucket, expected map[string]string) error {
	if b == nil {
		return errors.New("kv: missing data bucket")
	}
	seen := 0
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if v == nil {
			return errors.New("kv: unexpected nested bucket in data bucket")
		}
		expVal, ok := expected[string(k)]
		if !ok || expVal != string(v) {
			return errors.New("kv: database state conflicts with Raft")
		}
		seen++
	}
	if seen != len(expected) {
		return errors.New("kv: database state missing keys from Raft")
	}
	return nil
}

func openDatabase(path string) (*bolt.DB, dbMeta, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if err := InstallDatabase(path, nil); err != nil {
			if !errors.Is(err, os.ErrExist) {
				return nil, dbMeta{}, err
			}
		}
		info, err = os.Lstat(path)
	}
	if err != nil {
		return nil, dbMeta{}, fmt.Errorf("kv: stat database: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, dbMeta{}, errors.New("kv: database path must be a regular file")
	}
	if info.Size() == 0 {
		return nil, dbMeta{}, errors.New("kv: database file is empty")
	}

	db, err := bolt.Open(path, dbFileMode, &bolt.Options{Timeout: dbLockTimeout})
	if err != nil {
		return nil, dbMeta{}, fmt.Errorf("kv: open database: %w", err)
	}
	var meta dbMeta
	err = db.View(func(tx *bolt.Tx) error {
		var rerr error
		meta, rerr = readMeta(tx)
		return rerr
	})
	if err != nil {
		_ = db.Close()
		return nil, dbMeta{}, fmt.Errorf("kv: validate database metadata: %w", err)
	}
	return db, meta, nil
}
