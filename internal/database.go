package internal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/consensus"
)

const (
	dbSchemaVersion uint64 = 2
	dbFileMode             = 0600
	dbLockTimeout          = time.Second
)

var (
	dataBucket = []byte("data")
	metaBucket = []byte("metadata")

	metaSchemaKey   = []byte("schema_version")
	metaLastIdxKey  = []byte("last_applied_index")
	metaLastTermKey = []byte("last_applied_term")
)

type dbMeta struct {
	schema   uint64
	lastIdx  uint64
	lastTerm uint64
}

// --- Command validation ---

func validCommand(op string, idx, term uint64, key, val string) bool {
	if idx == 0 || term == 0 {
		return false
	}
	switch op {
	case consensus.OpSet:
		return key != "" && len(key) <= bolt.MaxKeySize && len(val) <= bolt.MaxValueSize
	case consensus.OpDel:
		return key != "" && val == "" && len(key) <= bolt.MaxKeySize
	default:
		return false
	}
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

	count := 0
	c := metaB.Cursor()
	for k, _ := c.First(); k != nil; k, _ = c.Next() {
		count++
	}
	if count != 3 {
		return dbMeta{}, fmt.Errorf("kv: unexpected metadata key count %d", count)
	}

	if (lastIdx == 0) != (lastTerm == 0) {
		return dbMeta{}, fmt.Errorf("kv: inconsistent watermark (%d,%d)", lastIdx, lastTerm)
	}
	if lastIdx == 0 {
		if k, _ := data.Cursor().First(); k != nil {
			return dbMeta{}, errors.New("kv: non-empty data bucket at index 0")
		}
	}

	return dbMeta{
		schema:   schema,
		lastIdx:  lastIdx,
		lastTerm: lastTerm,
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
	return putUint64Meta(metaB, metaLastTermKey, m.lastTerm)
}

// --- Database lifecycle (install, verify, open, restore) ---

func installEmptyDatabase(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("kv: create database dir: %w", err)
	}

	meta := dbMeta{schema: dbSchemaVersion}
	tmpPath, err := writeTempEmptyDatabase(path, meta)
	if err != nil {
		return err
	}
	defer os.Remove(tmpPath)

	if err := verifyDatabaseFile(tmpPath); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("kv: publish empty database: %w", err)
	}
	return syncParent(path)
}

func writeTempEmptyDatabase(path string, meta dbMeta) (string, error) {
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
		if _, err := tx.CreateBucket(dataBucket); err != nil {
			return err
		}
		if _, err := tx.CreateBucket(metaBucket); err != nil {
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

// writeTempSnapshotFile streams r to a private 0600 temp file next to path,
// fsyncs it, closes it, and verifies that it is a valid Nexus bbolt database.
func writeTempSnapshotFile(path string, r io.Reader) (string, dbMeta, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".restore-*")
	if err != nil {
		return "", dbMeta{}, err
	}
	tmpPath := tmp.Name()
	cleanup := func(err error) (string, dbMeta, error) {
		_ = os.Remove(tmpPath)
		return "", dbMeta{}, err
	}
	if err := tmp.Chmod(dbFileMode); err != nil {
		_ = tmp.Close()
		return cleanup(err)
	}
	written, err := io.Copy(tmp, r)
	if err != nil {
		_ = tmp.Close()
		return cleanup(fmt.Errorf("kv: write snapshot temp file: %w", err))
	}
	if written == 0 {
		_ = tmp.Close()
		return cleanup(errors.New("kv: snapshot stream is empty"))
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return cleanup(fmt.Errorf("kv: sync snapshot temp file: %w", err))
	}
	if err := tmp.Close(); err != nil {
		return cleanup(fmt.Errorf("kv: close snapshot temp file: %w", err))
	}
	meta, err := validateDatabaseFile(tmpPath)
	if err != nil {
		return cleanup(err)
	}
	return tmpPath, meta, nil
}

func validateDatabaseFile(path string) (dbMeta, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return dbMeta{}, fmt.Errorf("kv: stat database: %w", err)
	}
	if !info.Mode().IsRegular() {
		return dbMeta{}, errors.New("kv: database path must be a regular file")
	}
	if info.Size() == 0 {
		return dbMeta{}, errors.New("kv: database file is empty")
	}

	verifyDB, err := bolt.Open(path, dbFileMode, &bolt.Options{Timeout: dbLockTimeout, ReadOnly: true})
	if err != nil {
		return dbMeta{}, fmt.Errorf("kv: reopen database for verify: %w", err)
	}
	var meta dbMeta
	verifyErr := verifyDB.View(func(tx *bolt.Tx) error {
		var rerr error
		meta, rerr = readMeta(tx)
		return rerr
	})
	if closeErr := verifyDB.Close(); verifyErr == nil {
		verifyErr = closeErr
	}
	if verifyErr != nil {
		return dbMeta{}, fmt.Errorf("kv: verify database metadata: %w", verifyErr)
	}
	return meta, nil
}

func verifyDatabaseFile(path string) error {
	_, err := validateDatabaseFile(path)
	return err
}

func openDatabase(path string) (*bolt.DB, dbMeta, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		if err := installEmptyDatabase(path); err != nil {
			return nil, dbMeta{}, err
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
