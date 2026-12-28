package consensus

import (
	"github.com/hashicorp/raft"
)

type fsmSnapshot struct {
	handle SnapshotHandle
}

// Persist streams the point-in-time Store view into the Raft snapshot sink.
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		if _, err := s.handle.WriteTo(sink); err != nil {
			return err
		}
		return sink.Close()
	}()
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	return nil
}

// Release frees the underlying Store read transaction.
func (s *fsmSnapshot) Release() {
	s.handle.Release()
}
