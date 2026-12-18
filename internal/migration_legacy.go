//go:build legacy

package internal

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"mnah/nexus/internal/raft"
)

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
