package internal

import (
	"fmt"
	"os"
	"path/filepath"

	bolt "go.etcd.io/bbolt"
)

// saveDatabaseBackup writes a consistent online bbolt backup to path via
// Tx.WriteTo into a same-directory 0600 temp file, releasing the read
// transaction before fsync, atomic rename, and parent directory fsync.
// It does not compact the live database.
func saveDatabaseBackup(db *bolt.DB, path string) (lastIdx uint64, err error) {
	err = writeFileAtomic(path, func(f *os.File) error {
		return db.View(func(tx *bolt.Tx) error {
			meta, err := readMeta(tx)
			if err != nil {
				return err
			}
			lastIdx = meta.lastIdx
			_, err = tx.WriteTo(f)
			return err
		})
	})
	if err != nil {
		return 0, err
	}
	return lastIdx, nil
}

// writeFileAtomic creates a private 0600 temp file in the same directory as
// path, writes content via write, fsyncs, closes, atomically renames over
// path, and fsyncs the parent directory.
func writeFileAtomic(path string, write func(*os.File) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(dbFileMode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := write(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return syncParent(path)
}

func syncParent(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("sync parent dir: %w", err)
	}
	return nil
}
