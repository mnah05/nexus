package internal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"unicode/utf8"
)

// Read the source without opening a writer or starting snapshot workers.
func readOffline(path string) (Snapshot[string], []WALEntry, error) {
	var snap Snapshot[string]
	f, err := os.Open(path)
	if err != nil {
		return snap, nil, err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return snap, nil, err
	}
	snap, err = LoadSnapshot[string](path + ".snap")
	if err != nil {
		return snap, nil, err
	}
	// Legacy csv.Writer emitted literal CRLF inside quoted values and LF
	// between records. Protect those CR bytes from csv.Reader normalization.
	raw, err := io.ReadAll(f)
	if err != nil {
		return snap, nil, err
	}
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		return snap, nil, errors.New("incomplete legacy WAL")
	}
	raw = bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\r\r\n"))
	records, err := readRecords(bytes.NewReader(raw))
	return snap, records, err
}

// ExportLegacy reconstructs standalone state. Raft deployments must upgrade
// the matching histories together, including committed but unapplied entries.
func ExportLegacy(path string) (map[string]string, error) {
	for _, suffix := range []string{".raft", ".raft.log"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("found Raft files or inaccessible history, use upgrade")
		}
	}
	s, records, err := readOffline(path)
	if err != nil {
		return nil, err
	}
	if s.LastTerm != 0 {
		return nil, errors.New("not a standalone snapshot")
	}
	for _, e := range records {
		if e.Term != 0 || e.Op != OpSet && e.Op != OpDel {
			return nil, fmt.Errorf("invalid standalone entry %d", e.Idx)
		}
		if e.Idx <= s.LastIdx {
			continue
		}
		if e.Idx != s.LastIdx+1 {
			return nil, fmt.Errorf("missing standalone entry %d", s.LastIdx+1)
		}
		if e.Op == OpSet {
			s.Entries[e.Key] = e.Val
		} else {
			delete(s.Entries, e.Key)
		}
		s.LastIdx = e.Idx
	}
	return s.Entries, ValidateImport(s.Entries)
}

// ValidateImport checks that all keys and values in data are valid UTF-8 and
// satisfy the HTTP API's size and character constraints.
func ValidateImport(data map[string]string) error {
	if data == nil {
		return errors.New("expected a JSON object")
	}
	for k, v := range data {
		if !utf8.ValidString(k) || !utf8.ValidString(v) {
			return errors.New("invalid UTF-8 in import")
		}
		if err := validateKey(k); err != nil {
			return err
		}
		if err := validateVal(v); err != nil {
			return err
		}
	}
	return nil
}
