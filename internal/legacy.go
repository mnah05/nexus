package internal

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"unicode/utf8"

	"mnah/nexus/internal/raft"
)

// Snapshot is the legacy on-disk JSON wire format: a full copy of the
// key-value map along with the last applied WAL index and term.
type Snapshot[V any] struct {
	LastIdx  uint64       `json:"last_idx"`
	LastTerm uint64       `json:"last_term"`
	Entries  map[string]V `json:"entries"`
}

// LoadSnapshot restores a legacy Snapshot from path. If no snapshot file
// exists, it returns an empty Snapshot with nil error, so offline export and
// migration can fall back to the WAL.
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

// readRecords parses a legacy CSV WAL stream into contiguous entries.
func readRecords(src io.Reader) ([]raft.Entry, error) {
	r := csv.NewReader(src)
	var entries []raft.Entry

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

func entryFromRecord(rec []string) (raft.Entry, error) {
	if len(rec) != 5 {
		return raft.Entry{}, fmt.Errorf("wal: malformed record, want 5 fields got %d", len(rec))
	}
	idx, err := strconv.ParseUint(rec[0], 10, 64)
	if err != nil {
		return raft.Entry{}, fmt.Errorf("wal: bad idx: %w", err)
	}
	term, err := strconv.ParseUint(rec[2], 10, 64)
	if err != nil {
		return raft.Entry{}, fmt.Errorf("wal: bad term: %w", err)
	}
	return raft.Entry{
		Idx:  idx,
		Op:   raft.OpType(rec[1]),
		Term: term,
		Key:  rec[3],
		Val:  rec[4],
	}, nil
}
