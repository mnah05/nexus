package internal

import (
	"fmt"
	"strconv"
	"strings"
)

// OpType identifies the kind of mutation recorded in a WAL entry.
type OpType string

const (
	// OpSet stores or overwrites a key-value pair.
	OpSet OpType = "SET"
	// OpDel deletes a key from the store.
	OpDel OpType = "DEL"
	// OpNoop is a Raft leader-election barrier with no KV effect.
	OpNoop OpType = "NOOP"
)

// WALEntry is one decoded record in the KV write-ahead log.
type WALEntry struct {
	Idx  uint64
	Op   OpType
	Term uint64
	Key  string
	Val  string // unused/empty for OpDelete
}

func (e WALEntry) toRecord() []string {
	return []string{
		strconv.FormatUint(e.Idx, 10),
		string(e.Op),
		strconv.FormatUint(e.Term, 10),
		strings.ReplaceAll(e.Key, "\r\n", "\r\r\n"),
		// encoding/csv removes one CR before each LF, even inside quoted
		// fields. Preserve it so KV recovery matches the original Raft value.
		strings.ReplaceAll(e.Val, "\r\n", "\r\r\n"),
	}
}
func entryFromRecord(rec []string) (WALEntry, error) {
	if len(rec) != 5 {
		return WALEntry{}, fmt.Errorf("wal: malformed record, want 5 fields got %d", len(rec))
	}
	idx, err := strconv.ParseUint(rec[0], 10, 64)
	if err != nil {
		return WALEntry{}, fmt.Errorf("wal: bad idx: %w", err)
	}
	term, err := strconv.ParseUint(rec[2], 10, 64)
	if err != nil {
		return WALEntry{}, fmt.Errorf("wal: bad term: %w", err)
	}
	return WALEntry{
		Idx:  idx,
		Op:   OpType(rec[1]),
		Term: term,
		Key:  rec[3],
		Val:  rec[4],
	}, nil
}

func (e WALEntry) valid() bool {
	if e.Idx == 0 || e.Term == 0 {
		return false
	}
	switch e.Op {
	case OpNoop:
		return e.Key == "" && e.Val == ""
	case OpSet:
		return e.Key != ""
	case OpDel:
		return e.Key != "" && e.Val == ""
	}
	return false
}
