package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"unicode/utf8"

	bolt "go.etcd.io/bbolt"
)

// readOffline reads a legacy standalone WAL/snapshot pair without mutating files.
func readOffline(path string) (Snapshot[string], []legacyEntry, error) {
	var snap Snapshot[string]
	f, err := os.Open(path)
	if err != nil {
		return snap, nil, err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return snap, nil, err
	}
	current, statErr := os.Lstat(path)
	opened, openErr := f.Stat()
	if statErr != nil || openErr != nil || !os.SameFile(opened, current) || !opened.Mode().IsRegular() {
		return snap, nil, errors.New("wal: expected a stable regular file")
	}
	snap, err = LoadSnapshot[string](path + ".snap")
	if err != nil {
		return snap, nil, err
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		return snap, nil, err
	}
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		return snap, nil, errors.New("incomplete legacy WAL")
	}
	raw = protectQuotedCRLF(raw)
	records, err := readRecords(bytes.NewReader(raw))
	return snap, records, err
}

func protectQuotedCRLF(raw []byte) []byte {
	out := make([]byte, 0, len(raw))
	inQuotes := false
	fieldStart := true
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inQuotes {
			if c == '"' {
				out = append(out, c)
				if i+1 < len(raw) && raw[i+1] == '"' {
					out = append(out, raw[i+1])
					i++
				} else {
					inQuotes = false
					fieldStart = false
				}
			} else if c == '\r' && i+1 < len(raw) && raw[i+1] == '\n' {
				out = append(out, '\r', '\r', '\n')
				i++
			} else {
				out = append(out, c)
			}
			continue
		}
		if c == '"' && fieldStart {
			inQuotes = true
			fieldStart = false
			out = append(out, c)
		} else if c == ',' || c == '\n' {
			fieldStart = true
			out = append(out, c)
		} else if c == '\r' && i+1 < len(raw) && raw[i+1] == '\n' {
			out = append(out, '\r', '\n')
			i++
			fieldStart = true
		} else {
			fieldStart = false
			out = append(out, c)
		}
	}
	return out
}

// ExportLegacy reconstructs standalone term-zero legacy state from path.
func ExportLegacy(path string) (map[string]string, error) {
	for _, suffix := range []string{".raft", ".raft.log"} {
		if _, err := os.Lstat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			return nil, errors.New("found Raft files or inaccessible history, use export-raft")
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
		if e.Term != 0 || (e.Op != legacyOpSet && e.Op != legacyOpDel) || e.Key == "" || (e.Op == legacyOpDel && e.Val != "") {
			return nil, fmt.Errorf("invalid standalone entry %d", e.Idx)
		}
		if e.Idx <= s.LastIdx {
			continue
		}
		if e.Idx != s.LastIdx+1 {
			return nil, fmt.Errorf("missing standalone entry %d", s.LastIdx+1)
		}
		if e.Op == legacyOpSet {
			s.Entries[e.Key] = e.Val
		} else {
			delete(s.Entries, e.Key)
		}
		s.LastIdx = e.Idx
	}
	return s.Entries, ValidateImport(s.Entries)
}

// ExportLegacyRaft validates a legacy custom-Raft hard-state file (base+".raft")
// and returns the complete committed key-value state for offline migration into
// a fresh HashiCorp Raft cluster. If base+".db" is present, its contents are not
// modified and the committed log in base+".raft" remains authoritative.
func ExportLegacyRaft(base string) (map[string]string, error) {
	if base == "" {
		return nil, errors.New("export: empty base path")
	}
	raftPath := base
	if _, err := os.Lstat(base + ".raft"); err == nil {
		raftPath = base + ".raft"
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("export: stat %s.raft: %w", base, err)
	}

	var state legacyHardState
	if err := decodeStrictFileJSON(raftPath, &state); err != nil {
		return nil, err
	}
	if state.CommitIndex > uint64(len(state.Log)) {
		return nil, errors.New("export: invalid legacy raft commit index")
	}
	var prevTerm uint64
	for i, e := range state.Log {
		if !validLegacyEntry(e) || e.Idx != uint64(i+1) || e.Term < prevTerm || e.Term > state.CurrentTerm {
			return nil, fmt.Errorf("export: invalid legacy raft log entry at %d", i+1)
		}
		if (e.Op == legacyOpSet || e.Op == legacyOpDel) && len(e.Key) > bolt.MaxKeySize {
			return nil, fmt.Errorf("export: key length %d exceeds bbolt MaxKeySize at %d", len(e.Key), i+1)
		}
		if e.Op == legacyOpSet && len(e.Val) > bolt.MaxValueSize {
			return nil, fmt.Errorf("export: value length %d exceeds bbolt MaxValueSize at %d", len(e.Val), i+1)
		}
		prevTerm = e.Term
	}
	data := legacyStateAt(state.Log[:state.CommitIndex])
	if err := ValidateImport(data); err != nil {
		return nil, err
	}
	return data, nil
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

func openRegularFile(path string) (*os.File, os.FileInfo, error) {
	pre, err := os.Lstat(path)
	if err != nil {
		return nil, nil, err
	}
	if !pre.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("migrate: %s is not a regular file", path)
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}
	opened, err := f.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(pre, opened) {
		_ = f.Close()
		return nil, nil, fmt.Errorf("migrate: %s changed while opening", path)
	}
	return f, opened, nil
}

func decodeStrictFileJSON(path string, dst any) error {
	f, _, err := openRegularFile(path)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(f)
	if err != nil {
		return err
	}
	if !utf8.Valid(raw) {
		return fmt.Errorf("migrate: %s contains invalid UTF-8", path)
	}
	if HasLoneSurrogate(raw) {
		return fmt.Errorf("migrate: %s contains lone UTF-16 surrogate escape", path)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("migrate: decode %s: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("migrate: %s contains trailing data", path)
	}
	return nil
}
