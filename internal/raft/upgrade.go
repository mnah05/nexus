package raft

import (
	"errors"
	"os"
	"syscall"
)

// ReadLegacy reads a stopped node's checksummed, unversioned JSON files.
// Positive signed integers have exactly the same decimal encoding as uint64.
func ReadLegacy(path string, m Membership) (HardState, []WALEntry, error) {
	var h HardState
	f, err := os.Open(path + ".log")
	if err != nil {
		return h, nil, err
	}
	defer f.Close()
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		return h, nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return h, nil, err
	}
	if err = decodeRecord(raw, &h); err != nil {
		return h, nil, err
	}
	if h.Version != 0 || h.Voters != nil || h.NodeID != m.ID {
		return h, nil, errors.New("raft: expected unversioned metadata for the verified local ID")
	}
	h.Version, h.Voters = FormatVersion, m.Voters
	if !h.validVote() {
		return h, nil, errors.New("raft: vote outside verified membership")
	}
	s := fileStorage{log: f, ends: []int64{0}}
	entries, err := s.loadLog(h)
	return h, entries, err
}

// WriteUpgrade is only used in a newly created offline destination directory.
// Publish metadata last, after the retained log (including any pending suffix).
func WriteUpgrade(path string, h HardState, entries []WALEntry) error {
	f, err := os.OpenFile(path+".log", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	s := fileStorage{path: path, log: f, ends: []int64{0}}
	if err = errors.Join(s.Append(entries), f.Close()); err != nil {
		return err
	}
	return s.SaveHardState(h)
}
