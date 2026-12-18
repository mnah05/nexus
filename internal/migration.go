package internal

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"unicode/utf8"

	"mnah/nexus/internal/raft"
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

// UpgradeLegacy verifies the prior KV snapshot and every available record
// before creating any files. Compact the recovered prefix into one snapshot.
func UpgradeLegacy(src, dest string, m raft.Membership) error {
	snap, records, err := readOffline(src)
	if err != nil {
		return err
	}
	h, entries, err := raft.ReadLegacy(src+".raft", m)
	if err != nil {
		return err
	}
	if snap.LastIdx > h.CommitIndex || !maps.Equal(raft.StateAt(entries[:snap.LastIdx]), snap.Entries) {
		return errors.New("snapshot disagrees with committed Raft history")
	}
	if snap.LastTerm != 0 && (snap.LastIdx == 0 || snap.LastTerm != entries[snap.LastIdx-1].Term) {
		return errors.New("snapshot term mismatch")
	}
	for _, e := range records {
		if e.Idx > h.CommitIndex || e.Idx > snap.LastIdx+1 {
			return fmt.Errorf("invalid applied index %d", e.Idx)
		}
		expected := entries[e.Idx-1]
		// Some pre-membership Raft writers already protected CRLF. The
		// retained proposal distinguishes that encoding from a literal CR.
		if !e.matches(expected) {
			e.Val = strings.ReplaceAll(e.Val, "\r\r\n", "\r\n")
		}
		if !e.matches(expected) {
			return fmt.Errorf("KV WAL conflict at %d", e.Idx)
		}
		snap.LastIdx = max(snap.LastIdx, e.Idx)
	}
	if snap.LastIdx > 0 {
		snap.LastTerm = entries[snap.LastIdx-1].Term
	}
	snap.Entries = raft.StateAt(entries[:snap.LastIdx])
	if err = os.Mkdir(dest, 0700); err != nil {
		return err
	}
	if err = syncParent(dest); err != nil {
		return err
	}
	path := filepath.Join(dest, "wal.log")
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	if err = errors.Join(f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = SaveSnapshot(path+".snap", snap); err != nil {
		return err
	}
	return raft.WriteUpgrade(path+".raft", h, entries)
}
