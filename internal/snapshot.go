package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"
)

// Snapshot is the on-disk wire format: a full copy of the key-value map
// along with the last applied WAL index.
type Snapshot[V any] struct {
	LastIdx  uint64       `json:"last_idx"`
	LastTerm uint64       `json:"last_term"`
	Entries  map[string]V `json:"entries"`
}

// SaveSnapshot atomically persists a snapshot via temp file + rename,
// so a crash mid-write never leaves a partial snapshot behind.
func SaveSnapshot[V any](path string, snap Snapshot[V]) error {
	b, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	f, err := replaceFile(path, func(f *os.File) error {
		_, err := f.Write(b)
		return err
	})
	if f == nil {
		return err
	}
	return errors.Join(err, f.Close())
}

// After rename the caller owns the new descriptor even if directory sync
// fails. A WAL must never resume appending to the replaced inode.
func replaceFile(path string, write func(*os.File) error) (*os.File, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return nil, err
	}
	if err = write(tmp); err == nil {
		err = tmp.Sync()
	}
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return nil, err
	}
	return tmp, syncParent(path)
}

func syncParent(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// LoadSnapshot restores a Snapshot from path. If no snapshot file exists,
// it returns an empty Snapshot with nil error, so recovery can fall back to the WAL.
func LoadSnapshot[V any](path string) (Snapshot[V], error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return Snapshot[V]{Entries: make(map[string]V)}, nil
		}
		return Snapshot[V]{}, err
	}
	if !utf8.Valid(b) {
		return Snapshot[V]{}, errors.New("snapshot: invalid UTF-8")
	}
	var s Snapshot[V]
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&s); err != nil {
		return Snapshot[V]{}, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Snapshot[V]{}, errors.New("snapshot: trailing data")
	}
	if s.Entries == nil {
		return Snapshot[V]{}, errors.New("snapshot: missing entries")
	}
	return s, nil
}
