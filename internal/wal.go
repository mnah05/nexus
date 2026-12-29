package internal

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
)

// ErrClosed is returned when an operation is attempted on a closed WAL.
var ErrClosed = errors.New("wal: closed")

// WAL is an append-only, fsynced CSV write-ahead log for KV mutations.
type WAL struct {
	mu         sync.Mutex
	path       string
	file       *os.File
	writer     *csv.Writer
	nextIdx    uint64
	closed     bool
	failed     error
	beforeSync func() error
}

// Lock both the current WAL and its replacement before publishing a rename.
func lockWAL(f *os.File) error {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("wal: cannot acquire exclusive writer lock: %w", err)
	}
	return nil
}

// OpenWAL opens or creates the WAL at path, acquires an exclusive file lock,
// and scans existing records to initialize the next expected index.
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}

	if err := lockWAL(f); err != nil {
		f.Close()
		return nil, err
	}
	// Another process may have completed compaction between open and flock.
	current, statErr := os.Lstat(path)
	opened, openErr := f.Stat()
	if statErr != nil || openErr != nil || !os.SameFile(opened, current) || !opened.Mode().IsRegular() {
		f.Close()
		return nil, errors.New("wal: expected a stable regular file")
	}
	if err := syncParent(path); err != nil {
		f.Close()
		return nil, err
	}
	w := &WAL{
		path:    path,
		file:    f,
		writer:  csv.NewWriter(f),
		nextIdx: 1,
	}

	// Scan existing entries to set nextIdx properly if WAL already has data
	entries, err := w.readAllEntries()
	if err != nil {
		f.Close()
		return nil, err
	}
	if len(entries) > 0 {
		w.nextIdx = entries[len(entries)-1].Idx + 1
	}

	return w, nil
}

// AppendAt writes the next contiguous entry assigned by Raft.
func (w *WAL) AppendAt(idx uint64, op OpType, term uint64, key, val string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if idx == 0 || idx != w.nextIdx {
		return errors.New("wal: unexpected raft index")
	}
	return w.appendLocked(WALEntry{Idx: idx, Op: op, Term: term, Key: key, Val: val})
}

func (w *WAL) appendLocked(entry WALEntry) error {
	if !entry.valid() {
		return errors.New("wal: invalid raft entry")
	}
	if w.failed != nil {
		return w.failed
	}
	err := w.writer.Write(entry.toRecord())
	if err == nil {
		w.writer.Flush()
		err = w.writer.Error()
	}
	if err == nil {
		if w.beforeSync != nil {
			err = w.beforeSync()
		}
		if err == nil {
			err = w.file.Sync()
		}
	}
	if err != nil {
		// An ambiguous write must not be followed by another at the same index.
		w.failed = err
		return err
	}
	w.nextIdx++
	return nil
}

// TruncateBefore atomically replaces the WAL with entries after the snapshot.
func (w *WAL) TruncateBefore(watermark uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}
	size, err := w.walSize()
	if err != nil {
		return err
	}
	next, err := replaceFile(w.path, func(f *os.File) error {
		if err := lockWAL(f); err != nil {
			return err
		}
		r := csv.NewReader(io.NewSectionReader(w.file, 0, size))
		writer := csv.NewWriter(f)
		var lastIdx uint64
		for {
			rec, err := r.Read()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			entry, err := entryFromRecord(rec)
			if err != nil {
				return err
			}
			if entry.Idx == 0 || (lastIdx > 0 && lastIdx+1 != entry.Idx) {
				return errors.New("wal: invalid index sequence")
			}
			lastIdx = entry.Idx
			if entry.Idx > watermark {
				if err := writer.Write(entry.toRecord()); err != nil {
					return err
				}
			}
		}
		writer.Flush()
		return writer.Error()
	})
	if next == nil {
		return err
	}
	old := w.file
	w.file, w.writer = next, csv.NewWriter(next)
	w.failed = errors.Join(err, old.Close())
	return w.failed
}

// SetNextIdx resumes the counter from a recovered watermark.
func (w *WAL) SetNextIdx(n uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if n > w.nextIdx {
		w.nextIdx = n
	}
}

// Close flushes and closes the underlying log file. It is safe to call more
// than once; subsequent Appends fail with ErrClosed.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	w.writer.Flush()
	return errors.Join(w.failed, w.writer.Error(), w.file.Sync(), w.file.Close())
}

// ReadAll reads all entries from the log file.
func (w *WAL) ReadAll() ([]WALEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	w.writer.Flush()
	if err := w.writer.Error(); err != nil {
		return nil, err
	}
	return w.readAllEntries()
}

func (w *WAL) walSize() (int64, error) {
	info, err := w.file.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() > 0 {
		var tail [1]byte
		if _, err := w.file.ReadAt(tail[:], info.Size()-1); err != nil {
			return 0, err
		}
		if tail[0] != '\n' {
			return 0, errors.New("wal: incomplete final record")
		}
	}
	return info.Size(), nil
}

func (w *WAL) readAllEntries() ([]WALEntry, error) {
	size, err := w.walSize()
	if err != nil {
		return nil, err
	}
	return readRecords(io.NewSectionReader(w.file, 0, size))
}

func readRecords(src io.Reader) ([]WALEntry, error) {
	r := csv.NewReader(src)
	var entries []WALEntry

	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return entries, err
		}
		entry, err := entryFromRecord(rec)
		if err != nil {
			return entries, err
		}
		if entry.Idx == 0 || (len(entries) > 0 && entries[len(entries)-1].Idx+1 != entry.Idx) {
			return nil, errors.New("wal: invalid index sequence")
		}
		entries = append(entries, entry)
	}
	return entries, nil
}
