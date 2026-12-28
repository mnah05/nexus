package consensus

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// SnapshotHandle represents a consistent point-in-time read view of the KV
// store. Callers must invoke Release once finished with WriteTo so underlying
// read transactions and resources are freed.
type SnapshotHandle interface {
	WriteTo(w io.Writer) (int64, error)
	Release()
}

// Store is the storage contract implemented by internal.KV so the consensus
// package can drive state transitions without circular imports.
type Store interface {
	ApplyCommand(op string, index, term uint64, key, value string) error
	OpenSnapshot() (SnapshotHandle, error)
	RestoreSnapshot(r io.Reader) error
	LastApplied() (index, term uint64)
	MarkUnavailable(err error)
	Failure() error
}

// FSM implements raft.FSM on top of a Nexus Store.
type FSM struct {
	store   Store
	onFatal func(error)

	mu       sync.RWMutex
	fatalErr error
}

// NewFSM constructs an FSM backed by store. The optional onFatal callback is
// invoked once when a committed mutation or snapshot restore fails at the
// storage layer, allowing the owning Node to stop serving immediately.
func NewFSM(store Store, onFatal func(error)) (*FSM, error) {
	if store == nil {
		return nil, errors.New("consensus: nil store")
	}
	return &FSM{
		store:   store,
		onFatal: onFatal,
	}, nil
}

// Apply executes a committed Raft command log entry against the Store.
// Only raft.LogCommand entries are applied; other log types are ignored.
// Storage failures mark the node unavailable and stop further processing.
func (f *FSM) Apply(log *raft.Log) any {
	if log == nil {
		return errors.New("consensus: nil raft log entry")
	}
	if log.Type != raft.LogCommand {
		return nil
	}
	if err := f.Failure(); err != nil {
		return err
	}

	cmd, err := UnmarshalCommand(log.Data)
	if err != nil {
		return err
	}

	if err := f.store.ApplyCommand(cmd.Op, log.Index, log.Term, cmd.Key, cmd.Value); err != nil {
		f.recordFatal(fmt.Errorf("apply committed command at (%d,%d): %w", log.Index, log.Term, err))
		return err
	}
	return nil
}

// Snapshot opens a consistent point-in-time read view of the Store so
// Persist can stream it concurrently while Apply continues running.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	if err := f.Failure(); err != nil {
		return nil, err
	}
	handle, err := f.store.OpenSnapshot()
	if err != nil {
		return nil, fmt.Errorf("consensus: open snapshot: %w", err)
	}
	return &fsmSnapshot{handle: handle}, nil
}

// Restore replaces the Store contents from a Raft snapshot stream.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	if err := f.store.RestoreSnapshot(rc); err != nil {
		err = fmt.Errorf("consensus: restore snapshot: %w", err)
		f.recordFatal(err)
		return err
	}
	return nil
}

// Failure returns the first fatal storage error observed by the FSM, if any.
func (f *FSM) Failure() error {
	f.mu.RLock()
	err := f.fatalErr
	f.mu.RUnlock()
	if err != nil {
		return err
	}
	return f.store.Failure()
}

func (f *FSM) recordFatal(err error) {
	f.mu.Lock()
	first := f.fatalErr == nil
	if first {
		f.fatalErr = err
	}
	cb := f.onFatal
	f.mu.Unlock()

	f.store.MarkUnavailable(err)
	if first && cb != nil {
		cb(err)
	}
}
