package consensus

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"sync"
	"testing"

	"github.com/hashicorp/raft"
)

type memSnapshot struct {
	data []byte
}

func (s *memSnapshot) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(s.data)
	return int64(n), err
}

func (s *memSnapshot) Release() {}

type memStore struct {
	mu       sync.Mutex
	kv       map[string]string
	lastIdx  uint64
	lastTerm uint64
	failNext error
	fatalErr error
}

func newMemStore() *memStore {
	return &memStore{kv: make(map[string]string)}
}

func (s *memStore) ApplyCommand(op string, index, term uint64, key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr != nil {
		return s.fatalErr
	}
	if s.failNext != nil {
		err := s.failNext
		s.failNext = nil
		return err
	}
	if index <= s.lastIdx || term < s.lastTerm {
		return errors.New("non-monotonic index or term")
	}
	switch op {
	case OpSet:
		s.kv[key] = value
	case OpDel:
		delete(s.kv, key)
	default:
		return errors.New("bad op")
	}
	s.lastIdx = index
	s.lastTerm = term
	return nil
}

func (s *memStore) OpenSnapshot() (SnapshotHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	payload := struct {
		KV       map[string]string
		LastIdx  uint64
		LastTerm uint64
	}{
		KV:       maps.Clone(s.kv),
		LastIdx:  s.lastIdx,
		LastTerm: s.lastTerm,
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	return &memSnapshot{data: b}, nil
}

func (s *memStore) RestoreSnapshot(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var payload struct {
		KV       map[string]string
		LastIdx  uint64
		LastTerm uint64
	}
	if err := json.NewDecoder(r).Decode(&payload); err != nil {
		return err
	}
	s.kv = payload.KV
	if s.kv == nil {
		s.kv = make(map[string]string)
	}
	s.lastIdx = payload.LastIdx
	s.lastTerm = payload.LastTerm
	return nil
}

func (s *memStore) LastApplied() (uint64, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastIdx, s.lastTerm
}

func (s *memStore) MarkUnavailable(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fatalErr == nil {
		s.fatalErr = err
	}
}

func (s *memStore) Failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fatalErr
}

func (s *memStore) snapshotMap() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.kv)
}

type bufSink struct {
	bytes.Buffer
	canceled bool
	closed   bool
}

func (b *bufSink) ID() string    { return "mem-sink" }
func (b *bufSink) Cancel() error { b.canceled = true; return nil }
func (b *bufSink) Close() error  { b.closed = true; return nil }

func TestFSMApplyNonconsecutiveAndSnapshotRestore(t *testing.T) {
	store := newMemStore()
	fsm, err := NewFSM(store, nil)
	if err != nil {
		t.Fatal(err)
	}

	mustMarshal := func(cmd Command) []byte {
		b, err := MarshalCommand(cmd)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	// Internal log entries are ignored.
	if res := fsm.Apply(&raft.Log{Index: 1, Term: 1, Type: raft.LogConfiguration}); res != nil {
		t.Fatalf("expected nil for LogConfiguration, got %v", res)
	}
	if res := fsm.Apply(&raft.Log{Index: 2, Term: 1, Type: raft.LogNoop}); res != nil {
		t.Fatalf("expected nil for LogNoop, got %v", res)
	}

	// Nonconsecutive command indices: 3, 4, 6.
	if res := fsm.Apply(&raft.Log{Index: 3, Term: 1, Type: raft.LogCommand, Data: mustMarshal(Command{Op: OpSet, Key: "x", Value: "10"})}); res != nil {
		t.Fatalf("apply 3 failed: %v", res)
	}
	if res := fsm.Apply(&raft.Log{Index: 4, Term: 1, Type: raft.LogCommand, Data: mustMarshal(Command{Op: OpSet, Key: "y", Value: "20"})}); res != nil {
		t.Fatalf("apply 4 failed: %v", res)
	}
	if res := fsm.Apply(&raft.Log{Index: 6, Term: 2, Type: raft.LogCommand, Data: mustMarshal(Command{Op: OpDel, Key: "x"})}); res != nil {
		t.Fatalf("apply 6 failed: %v", res)
	}

	snap, err := fsm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	sink := &bufSink{}
	if err := snap.Persist(sink); err != nil {
		t.Fatal(err)
	}
	snap.Release()
	if !sink.closed || sink.canceled {
		t.Fatalf("unexpected sink state: closed=%v canceled=%v", sink.closed, sink.canceled)
	}

	dstStore := newMemStore()
	dstFSM, err := NewFSM(dstStore, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := dstFSM.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if got := dstStore.snapshotMap(); !maps.Equal(got, map[string]string{"y": "20"}) {
		t.Fatalf("restored map = %v, want {y:20}", got)
	}
	idx, term := dstStore.LastApplied()
	if idx != 6 || term != 2 {
		t.Fatalf("restored watermark = (%d,%d), want (6,2)", idx, term)
	}
}

func TestFSMFatalStorageFailureStopsProcessing(t *testing.T) {
	store := newMemStore()
	var fatalCalls int
	fsm, err := NewFSM(store, func(error) { fatalCalls++ })
	if err != nil {
		t.Fatal(err)
	}

	diskErr := errors.New("disk full")
	store.failNext = diskErr

	data, _ := MarshalCommand(Command{Op: OpSet, Key: "a", Value: "1"})
	res := fsm.Apply(&raft.Log{Index: 3, Term: 1, Type: raft.LogCommand, Data: data})
	if err, ok := res.(error); !ok || !errors.Is(err, diskErr) {
		t.Fatalf("expected diskErr, got %v", res)
	}
	if fatalCalls != 1 {
		t.Fatalf("onFatal called %d times, want 1", fatalCalls)
	}

	// Subsequent command must fail closed without applying.
	data2, _ := MarshalCommand(Command{Op: OpSet, Key: "b", Value: "2"})
	if res := fsm.Apply(&raft.Log{Index: 4, Term: 1, Type: raft.LogCommand, Data: data2}); res == nil {
		t.Fatal("expected subsequent apply after fatal storage error to fail")
	}
	if len(store.snapshotMap()) != 0 {
		t.Fatalf("store mutated after fatal error: %v", store.snapshotMap())
	}
}
