package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"syscall"
	"unicode/utf8"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

// Read the source without opening a writer or starting snapshot workers.
func readOffline(path string) (Snapshot[string], []raft.Entry, error) {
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
	// Legacy csv.Writer emitted literal CRLF inside quoted values and LF
	// between records. Protect only CRLF inside quoted fields from csv.Reader
	// normalization so CRLF-terminated records and blank lines parse cleanly.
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
		if e.Term != 0 || (e.Op != raft.OpSet && e.Op != raft.OpDel) || e.Key == "" || (e.Op == raft.OpDel && e.Val != "") {
			return nil, fmt.Errorf("invalid standalone entry %d", e.Idx)
		}
		if e.Idx <= s.LastIdx {
			continue
		}
		if e.Idx != s.LastIdx+1 {
			return nil, fmt.Errorf("missing standalone entry %d", s.LastIdx+1)
		}
		if e.Op == raft.OpSet {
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

func isMember(m raft.Membership, id string) bool {
	if id == m.ID {
		return true
	}
	for _, peer := range m.Peers {
		if peer == id {
			return true
		}
	}
	return false
}

func checkBoltEntrySize(e raft.Entry) error {
	if (e.Op == raft.OpSet || e.Op == raft.OpDel) && len(e.Key) > bolt.MaxKeySize {
		return fmt.Errorf("key length %d exceeds bbolt MaxKeySize %d", len(e.Key), bolt.MaxKeySize)
	}
	if e.Op == raft.OpSet && len(e.Val) > bolt.MaxValueSize {
		return fmt.Errorf("value length %d exceeds bbolt MaxValueSize %d", len(e.Val), bolt.MaxValueSize)
	}
	return nil
}

// Migrate validates a legacy Raft WAL (base), optional legacy snapshot
// (base+".snap"), and Raft hard state (base+".raft") against membership, then
// creates the authoritative bbolt database at base+".db" with the exact
// recovered applied prefix. Legacy files are never modified and an existing
// destination database is never overwritten.
func Migrate(base string, membership raft.Membership) error {
	if base == "" {
		return errors.New("migrate: empty base path")
	}
	expected, err := raft.NewMembership(membership.ID, membership.Peers)
	if err != nil {
		return fmt.Errorf("migrate: invalid membership: %w", err)
	}
	if membership.ClusterID != "" && membership.ClusterID != expected.ClusterID {
		return errors.New("migrate: membership cluster ID mismatch")
	}
	membership = expected

	dbPath := base + ".db"
	if _, err := os.Lstat(dbPath); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return fmt.Errorf("migrate: destination %s already exists", dbPath)
		}
		return fmt.Errorf("migrate: check destination %s: %w", dbPath, err)
	}

	// Hold an exclusive nonblocking flock on the stable legacy WAL for the
	// entire migration so no concurrent writer or migrator can interfere.
	walFile, walInfo, err := openRegularFile(base)
	if err != nil {
		return fmt.Errorf("migrate: open legacy WAL: %w", err)
	}
	defer walFile.Close()
	if err := syscall.Flock(int(walFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("migrate: lock legacy WAL: %w", err)
	}
	current, err := os.Lstat(base)
	if err != nil || !current.Mode().IsRegular() || !os.SameFile(walInfo, current) {
		return errors.New("migrate: legacy WAL replaced before locking")
	}

	// Load and strictly validate Raft hard state.
	var state raft.HardState
	if err := decodeStrictFileJSON(base+".raft", &state); err != nil {
		return err
	}
	if state.NodeID != membership.ID || state.ClusterID != membership.ClusterID {
		return errors.New("migrate: raft identity mismatch")
	}
	if state.CommitIndex > uint64(len(state.Log)) {
		return errors.New("migrate: invalid raft commit index")
	}
	if state.VotedFor != "" && !isMember(membership, state.VotedFor) {
		return errors.New("migrate: invalid persisted vote")
	}
	var prevRaftTerm uint64
	for i, entry := range state.Log {
		if !validEntry(entry.Op, entry.Idx, entry.Term, entry.Key, entry.Val) ||
			entry.Idx != uint64(i+1) ||
			entry.Term < prevRaftTerm ||
			entry.Term > state.CurrentTerm {
			return fmt.Errorf("migrate: invalid raft log entry at %d", i+1)
		}
		if err := checkBoltEntrySize(entry); err != nil {
			return fmt.Errorf("migrate: raft log entry at %d: %w", i+1, err)
		}
		prevRaftTerm = entry.Term
	}
	committed := state.Log[:state.CommitIndex]

	// Load and strictly validate optional legacy snapshot.
	snapPath := base + ".snap"
	snap := Snapshot[string]{Entries: make(map[string]string)}
	if _, err := os.Lstat(snapPath); err == nil {
		snap = Snapshot[string]{}
		if err := decodeStrictFileJSON(snapPath, &snap); err != nil {
			return err
		}
		if snap.Entries == nil {
			return errors.New("migrate: snapshot missing entries")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("migrate: stat legacy snapshot: %w", err)
	}
	if (snap.LastIdx == 0) != (snap.LastTerm == 0) || (snap.LastIdx == 0 && len(snap.Entries) > 0) {
		return errors.New("migrate: invalid snapshot watermark")
	}
	if snap.LastIdx > uint64(len(committed)) ||
		(snap.LastIdx > 0 && committed[snap.LastIdx-1].Term != snap.LastTerm) ||
		!maps.Equal(raft.StateAt(committed[:snap.LastIdx]), snap.Entries) {
		return fmt.Errorf("migrate: snapshot at (%d,%d) conflicts with Raft", snap.LastIdx, snap.LastTerm)
	}

	// Read and strictly validate the legacy Raft WAL. Unlike standalone
	// ExportLegacy, Raft WAL records already protect embedded CRLF values.
	raw, err := io.ReadAll(walFile)
	if err != nil {
		return fmt.Errorf("migrate: read legacy WAL: %w", err)
	}
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		return errors.New("migrate: incomplete legacy WAL")
	}
	records, err := readRecords(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("migrate: parse legacy WAL: %w", err)
	}

	lastIdx, lastTerm := snap.LastIdx, snap.LastTerm
	var prevWALTerm uint64
	for _, e := range records {
		if !validEntry(e.Op, e.Idx, e.Term, e.Key, e.Val) || e.Term < prevWALTerm {
			return fmt.Errorf("migrate: invalid WAL record %d", e.Idx)
		}
		prevWALTerm = e.Term
		if e.Idx > uint64(len(committed)) || e != committed[e.Idx-1] {
			return fmt.Errorf("migrate: WAL record at (%d,%d) conflicts with Raft", e.Idx, e.Term)
		}
		if e.Idx <= snap.LastIdx {
			if e.Term > snap.LastTerm || (e.Idx == snap.LastIdx && e.Term != snap.LastTerm) {
				return fmt.Errorf("migrate: WAL disagrees with snapshot at %d", e.Idx)
			}
			continue
		}
		if e.Idx != lastIdx+1 || e.Term < lastTerm {
			return fmt.Errorf("migrate: inconsistent WAL at %d", e.Idx)
		}
		lastIdx, lastTerm = e.Idx, e.Term
	}

	// Preserve the exact applied watermark even when commitIndex is ahead.
	return InstallDatabase(dbPath, committed[:lastIdx])
}
