package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"
)

type HardState struct {
	NodeID      string
	ClusterID   string
	CurrentTerm uint64
	VotedFor    string
	CommitIndex uint64
	Log         []Entry
}

// StateAt reconstructs the KV state represented by a log prefix.
func StateAt(entries []Entry) map[string]string {
	state := make(map[string]string)

	for _, entry := range entries {
		switch entry.Op {
		case OpSet:
			state[entry.Key] = entry.Val

		case OpDel:
			delete(state, entry.Key)

		case OpNoop:
			// NOOP does not modify the KV state.
		}
	}

	return state
}

// persist saves the current Raft state to disk.
// The caller must hold n.mu.
func (n *Node) persist() error {
	state := HardState{
		NodeID:      n.id,
		ClusterID:   n.clusterID,
		CurrentTerm: n.currTerm,
		VotedFor:    n.votedFor,
		CommitIndex: n.commitIndex,
		Log:         n.log,
	}

	data, err := json.Marshal(state)
	if err != nil {
		return err
	}

	dir := filepath.Dir(n.statePath)

	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	file, err := os.CreateTemp(dir, ".raft-*")
	if err != nil {
		return err
	}

	defer os.Remove(file.Name())
	defer file.Close()

	if _, err := file.Write(data); err != nil {
		return err
	}

	if err := file.Sync(); err != nil {
		return err
	}

	if err := file.Close(); err != nil {
		return err
	}

	if err := os.Rename(file.Name(), n.statePath); err != nil {
		return err
	}

	// Persist the directory metadata after the rename.
	directory, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer directory.Close()

	return directory.Sync()
}

// loadState reads the previously persisted Raft state.
func loadState(path string) (HardState, error) {
	var state HardState

	data, err := os.ReadFile(path)
	if err != nil {
		return state, err
	}

	if !utf8.Valid(data) {
		return state, fmt.Errorf("invalid UTF-8 in raft state")
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&state); err != nil {
		return state, err
	}

	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return state, fmt.Errorf("trailing data in raft state")
	}

	return state, nil
}

func (n *Node) restore() error {
	state, err := loadState(n.statePath)

	if os.IsNotExist(err) {
		// A fresh node must not have previously applied data.
		if n.store.LastIdx() != 0 {
			return fmt.Errorf("raft state missing for existing KV data")
		}

		if err := n.store.ValidateHistory(nil); err != nil {
			return err
		}

		return n.persist()
	}

	if err != nil {
		return err
	}

	if state.NodeID != n.id ||
		state.ClusterID != n.clusterID {
		return fmt.Errorf("raft identity mismatch")
	}

	n.currTerm = state.CurrentTerm
	n.votedFor = state.VotedFor
	n.log = state.Log
	n.commitIndex = state.CommitIndex

	if n.commitIndex > uint64(len(n.log)) {
		return fmt.Errorf("invalid commit index")
	}

	if n.votedFor != "" && !n.isMember(n.votedFor) {
		return fmt.Errorf("invalid persisted vote")
	}

	// Validate log entries, indexes, and terms.
	var previousTerm uint64

	for i, entry := range n.log {
		if !validEntry(entry) ||
			entry.Idx != uint64(i+1) ||
			entry.Term < previousTerm ||
			entry.Term > n.currTerm {
			return fmt.Errorf("invalid raft log entry")
		}

		previousTerm = entry.Term
	}

	n.lastApplied = n.store.LastIdx()

	if n.lastApplied > n.commitIndex {
		return fmt.Errorf("KV state is ahead of raft commit index")
	}

	if n.lastApplied > 0 {
		entry := n.log[n.lastApplied-1]

		if entry.Term != n.store.LastTerm() {
			return fmt.Errorf("KV and raft term mismatch")
		}
	}

	// Verify that the recovered KV snapshot and WAL agree
	// with the committed Raft history.
	if err := n.store.ValidateHistory(
		n.log[:n.commitIndex],
	); err != nil {
		return err
	}

	// Replay committed entries that were not applied
	// before the previous shutdown.
	return n.applyCommitted()
}
