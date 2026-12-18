package raft

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"slices"
	"syscall"
)

// FormatVersion is the current on-disk Raft metadata format version.
const FormatVersion = 1

// HardState is replaced atomically. The log is synced before CommitIndex advances.
type HardState struct {
	Version     uint
	Voters      []string
	NodeID      string
	CurrentTerm uint64
	VotedFor    string
	CommitIndex uint64
}

type fileStorage struct {
	path string
	log  *os.File
	// ends[i] is the byte offset immediately after entry i.
	ends       []int64
	beforeSync func(HardState) error
}

// Each record is a checksum, a space, JSON and a newline. JSON escapes embedded
// newlines, so a missing final delimiter identifies a torn append.
func encodeRecord(v any) ([]byte, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "%08x %s\n", crc32.ChecksumIEEE(data), data), nil
}

func decodeRecord(line []byte, v any) error {
	sum, data, ok := bytes.Cut(line, []byte(" "))
	if !ok || len(data) == 0 || data[len(data)-1] != '\n' {
		return errors.New("incomplete record")
	}
	data = data[:len(data)-1]
	if string(sum) != fmt.Sprintf("%08x", crc32.ChecksumIEEE(data)) {
		return errors.New("checksum mismatch")
	}
	return json.Unmarshal(data, v)
}

func readOrInitHardState(path string, m Membership, applied uint64) (HardState, bool, error) {
	var h HardState
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		if applied != 0 {
			return h, false, errors.New("raft: existing KV data lacks Raft history; restore matching Raft files or use a fresh data path")
		}
		h.NodeID, h.Version, h.Voters = m.ID, FormatVersion, m.Voters
		return h, true, nil
	}
	if err != nil {
		return h, false, err
	}
	if err = decodeRecord(raw, &h); err != nil {
		return h, false, fmt.Errorf("raft: invalid hard state: %w", err)
	}
	if h.Version != FormatVersion {
		return h, false, fmt.Errorf("raft: unsupported metadata version %d, offline upgrade required", h.Version)
	}
	if !slices.Equal(h.Voters, m.Voters) || h.NodeID != m.ID || !h.validVote() || applied > h.CommitIndex {
		return h, false, fmt.Errorf("raft: inconsistent state or membership for %q (stored node %q, applied %d, committed %d)", m.ID, h.NodeID, applied, h.CommitIndex)
	}
	return h, false, nil
}

// load opens a matching metadata and log pair or initializes an empty deployment.
func load(path string, m Membership, applied uint64) (*fileStorage, HardState, []Entry, error) {
	h, fresh, err := readOrInitHardState(path, m, applied)
	if err != nil {
		return nil, h, nil, err
	}
	flags := os.O_RDWR | os.O_APPEND
	if fresh {
		flags |= os.O_CREATE | os.O_EXCL
	}
	f, err := os.OpenFile(path+".log", flags, 0600)
	if err != nil {
		return nil, h, nil, fmt.Errorf("raft: open matching log: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, h, nil, fmt.Errorf("raft: lock log: %w", err)
	}
	s := &fileStorage{path: path, log: f, ends: []int64{0}}
	if fresh {
		if err = f.Sync(); err == nil {
			err = s.SaveHardState(h)
		}
		if err != nil {
			f.Close()
			return nil, h, nil, err
		}
	}
	entries, err := s.loadLog(h)
	// A process may have exited after write but before sync. Make complete
	// recovered records durable before acknowledging a matching retransmission.
	if err == nil && !fresh {
		err = f.Sync()
	}
	if err != nil {
		f.Close()
		return nil, h, nil, err
	}
	return s, h, entries, nil
}

func (h HardState) validVote() bool {
	return h.VotedFor == "" || h.CurrentTerm > 0 && slices.Contains(h.Voters, h.VotedFor)
}

func validEntry(e Entry, index, prevTerm, term uint64) bool {
	if e.Idx != index || index == 0 || e.Term == 0 || e.Term < prevTerm || e.Term > term {
		return false
	}
	return e.validCommand()
}

func (e Entry) validCommand() bool {
	switch e.Op {
	case OpSet:
		return e.Key != ""
	case OpDel:
		return e.Key != "" && e.Val == ""
	case OpNoop:
		return e.Key == "" && e.Val == ""
	}
	return false
}

func (s *fileStorage) loadLog(h HardState) ([]Entry, error) {
	r := bufio.NewReader(s.log)
	var entries []Entry
	var prev uint64
	for {
		line, err := r.ReadBytes('\n')
		index := uint64(len(entries)) + 1
		if err == io.EOF {
			if h.CommitIndex >= index {
				return nil, fmt.Errorf("raft: missing committed entry %d", index)
			}
			if len(line) > 0 {
				return nil, fmt.Errorf("raft: incomplete entry %d", index)
			}
			return entries, nil
		}
		if err != nil {
			return nil, err
		}
		var e Entry
		if err := decodeRecord(line, &e); err != nil {
			return nil, fmt.Errorf("raft: entry %d: %w", index, err)
		}
		if !validEntry(e, index, prev, h.CurrentTerm) {
			return nil, fmt.Errorf("raft: invalid log entry %d", index)
		}
		entries = append(entries, e)
		prev = e.Term
		s.ends = append(s.ends, s.ends[index-1]+int64(len(line)))
	}
}

func (s *fileStorage) SaveHardState(h HardState) error {
	line, err := encodeRecord(h)
	if err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	defer dir.Close()
	tmp, err := os.CreateTemp(dir.Name(), filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(line); err == nil {
		if s.beforeSync != nil {
			err = s.beforeSync(h)
		}
		if err == nil {
			err = tmp.Sync()
		}
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), s.path); err != nil {
		return err
	}
	return dir.Sync()
}

func (s *fileStorage) Append(entries []Entry) error {
	for _, e := range entries {
		line, err := encodeRecord(e)
		if err != nil {
			return err
		}
		if _, err = s.log.Write(line); err != nil {
			return err
		}
		s.ends = append(s.ends, s.ends[len(s.ends)-1]+int64(len(line)))
	}
	return s.log.Sync()
}

func (s *fileStorage) TruncateFrom(index uint64) error {
	if index == 0 || index > uint64(len(s.ends)) {
		return errors.New("raft: invalid truncation index")
	}
	if err := s.log.Truncate(s.ends[index-1]); err != nil {
		return err
	}
	s.ends = s.ends[:index]
	return s.log.Sync()
}

func (s *fileStorage) Close() error { return s.log.Close() }
