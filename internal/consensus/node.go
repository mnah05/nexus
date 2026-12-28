package consensus

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	bolt "go.etcd.io/bbolt"
)

var (
	// ErrNotLeader indicates the node is not currently the Raft leader.
	ErrNotLeader = errors.New("consensus: not leader")
	// ErrUnavailable indicates the node is shut down, failed, or unable to reach consensus.
	ErrUnavailable = errors.New("consensus: unavailable")
)

const (
	// RaftDBFile is the filename for the combined Raft log and stable store.
	RaftDBFile = "raft.db"
	// SnapshotsDir is the directory name under DataDir used by FileSnapshotStore.
	SnapshotsDir = "snapshots"
)

// Node is a thin wrapper around HashiCorp Raft, its TCP transport, and BoltDB
// log/stable storage.
type Node struct {
	raft          *raft.Raft
	transport     *raft.NetworkTransport
	store         *raftboltdb.BoltStore
	snapshotStore raft.SnapshotStore
	fsm           *FSM
	kv            Store
	cfg           Config
	members       []Member
	membersByID   map[string]Member
	membersByRaft map[string]Member
	clusterID     string

	mu       sync.RWMutex
	fatalErr error
	closed   bool
}

// OpenNode initializes a HashiCorp Raft node backed by store.
//
// Initialization order:
//  1. Apply defaults and validate node configuration.
//  2. Create the data directory (caller prepares a fresh KV store in DataDir).
//  3. Initialize the FSM with fatal-error propagation.
//  4. Open the raft-boltdb store (implements both LogStore and StableStore).
//  5. Create the file snapshot store.
//  6. Initialize the TCP transport.
//  7. Check for existing Raft state via raft.HasExistingState.
//  8. Construct the Raft instance with raft.NewRaft.
//  9. Bootstrap only when Bootstrap is true and no prior state exists.
func OpenNode(cfg Config, kvStore Store) (*Node, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if kvStore == nil {
		return nil, errors.New("consensus: nil store")
	}

	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("consensus: create data dir: %w", err)
	}

	members := append([]Member(nil), cfg.Members...)
	byID := make(map[string]Member, len(members))
	byRaft := make(map[string]Member, len(members))
	for _, m := range members {
		byID[m.ID] = m
		byRaft[m.RaftAddr] = m
	}

	n := &Node{
		kv:            kvStore,
		cfg:           cfg,
		members:       members,
		membersByID:   byID,
		membersByRaft: byRaft,
		clusterID:     ClusterID(members),
	}

	fsm, err := NewFSM(kvStore, n.markFatal)
	if err != nil {
		return nil, err
	}
	n.fsm = fsm

	raftDBPath := filepath.Join(cfg.DataDir, RaftDBFile)
	boltStore, err := raftboltdb.New(raftboltdb.Options{
		Path: raftDBPath,
		BoltOptions: &bolt.Options{
			Timeout: time.Second,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("consensus: open raft bolt store: %w", err)
	}
	n.store = boltStore

	logger := hclog.New(&hclog.LoggerOptions{
		Name:   "nexus-raft",
		Level:  hclog.LevelFromString(cfg.LogLevel),
		Output: cfg.LogOutput,
	})

	snapshotStore, err := raft.NewFileSnapshotStoreWithLogger(cfg.DataDir, cfg.SnapshotRetain, logger)
	if err != nil {
		_ = boltStore.Close()
		return nil, fmt.Errorf("consensus: open snapshot store: %w", err)
	}
	n.snapshotStore = snapshotStore

	advertiseAddr, err := net.ResolveTCPAddr("tcp", cfg.AdvertiseAddr)
	if err != nil {
		_ = boltStore.Close()
		return nil, fmt.Errorf("consensus: resolve advertise address %q: %w", cfg.AdvertiseAddr, err)
	}
	transport, err := raft.NewTCPTransportWithLogger(cfg.RaftAddr, advertiseAddr, cfg.MaxPool, cfg.TransportTimeout, logger)
	if err != nil {
		_ = boltStore.Close()
		return nil, fmt.Errorf("consensus: create TCP transport on %q: %w", cfg.RaftAddr, err)
	}
	n.transport = transport

	hasState, err := raft.HasExistingState(boltStore, boltStore, snapshotStore)
	if err != nil {
		_ = transport.Close()
		_ = boltStore.Close()
		return nil, fmt.Errorf("consensus: inspect existing raft state: %w", err)
	}

	raftCfg := raft.DefaultConfig()
	raftCfg.LocalID = raft.ServerID(cfg.NodeID)
	raftCfg.Logger = logger
	if cfg.HeartbeatTimeout > 0 {
		raftCfg.HeartbeatTimeout = cfg.HeartbeatTimeout
	}
	if cfg.ElectionTimeout > 0 {
		raftCfg.ElectionTimeout = cfg.ElectionTimeout
	}
	if cfg.CommitTimeout > 0 {
		raftCfg.CommitTimeout = cfg.CommitTimeout
	}
	if cfg.LeaderLeaseTimeout > 0 {
		raftCfg.LeaderLeaseTimeout = cfg.LeaderLeaseTimeout
	}
	if cfg.SnapshotInterval > 0 {
		raftCfg.SnapshotInterval = cfg.SnapshotInterval
	}
	if cfg.SnapshotThreshold > 0 {
		raftCfg.SnapshotThreshold = cfg.SnapshotThreshold
	}

	r, err := raft.NewRaft(raftCfg, fsm, boltStore, boltStore, snapshotStore, transport)
	if err != nil {
		_ = transport.Close()
		_ = boltStore.Close()
		return nil, fmt.Errorf("consensus: create raft node: %w", err)
	}
	n.raft = r

	if cfg.Bootstrap && !hasState {
		bootCfg := RaftConfiguration(members)
		if err := r.BootstrapCluster(bootCfg).Error(); err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			_ = r.Shutdown().Error()
			_ = transport.Close()
			_ = boltStore.Close()
			return nil, fmt.Errorf("consensus: bootstrap cluster: %w", err)
		}
	}

	return n, nil
}

// Submit proposes a Command to Raft and waits until it is committed and applied
// to the FSM, or until ctx is cancelled / ApplyTimeout elapses.
func (n *Node) Submit(ctx context.Context, cmd Command) (uint64, error) {
	if !n.Ready() {
		return 0, n.unavailableErr()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	data, err := MarshalCommand(cmd)
	if err != nil {
		return 0, err
	}

	timeout := n.cfg.ApplyTimeout
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return 0, context.DeadlineExceeded
		}
		if remaining < timeout {
			timeout = remaining
		}
	}

	future := n.raft.Apply(data, timeout)
	errCh := make(chan error, 1)
	go func() {
		errCh <- future.Error()
	}()

	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case err := <-errCh:
		if err != nil {
			if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
				return 0, ErrNotLeader
			}
			if errors.Is(err, raft.ErrRaftShutdown) {
				return 0, ErrUnavailable
			}
			return 0, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
	}

	if resp := future.Response(); resp != nil {
		if respErr, ok := resp.(error); ok {
			return 0, respErr
		}
	}
	return future.Index(), nil
}

// Snapshot forces a Raft FSM snapshot and log compaction cycle.
func (n *Node) Snapshot() (raft.SnapshotMeta, error) {
	if !n.Ready() {
		return raft.SnapshotMeta{}, n.unavailableErr()
	}
	future := n.raft.Snapshot()
	if err := future.Error(); err != nil {
		return raft.SnapshotMeta{}, err
	}
	meta, rc, err := future.Open()
	if err != nil {
		return raft.SnapshotMeta{}, err
	}
	_ = rc.Close()
	return *meta, nil
}

// Barrier waits for all preceding Raft log entries to be applied to the FSM.
func (n *Node) Barrier(timeout time.Duration) error {
	if !n.Ready() {
		return n.unavailableErr()
	}
	if timeout <= 0 {
		timeout = n.cfg.ApplyTimeout
	}
	return n.raft.Barrier(timeout).Error()
}

// VerifyLeader verifies this node is still the active Raft leader.
func (n *Node) VerifyLeader() error {
	if !n.Ready() {
		return n.unavailableErr()
	}
	if err := n.raft.VerifyLeader().Error(); err != nil {
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, raft.ErrLeadershipLost) {
			return ErrNotLeader
		}
		return err
	}
	return nil
}

// IsLeader reports whether this node is ready and currently holds leadership.
func (n *Node) IsLeader() bool {
	return n.Ready() && n.raft.State() == raft.Leader
}

// Ready reports whether this node is open, running, and free of fatal storage errors.
func (n *Node) Ready() bool {
	n.mu.RLock()
	ok := !n.closed && n.fatalErr == nil
	n.mu.RUnlock()
	if !ok {
		return false
	}
	if n.kv.Failure() != nil {
		return false
	}
	return n.raft.State() != raft.Shutdown
}

// LeaderHTTPAddr returns the HTTP address of the current leader, or empty string if unknown.
func (n *Node) LeaderHTTPAddr() string {
	addr, id := n.raft.LeaderWithID()
	return n.lookupLeaderHTTP(string(id), string(addr))
}

// Stats returns the raw HashiCorp Raft stats map.
func (n *Node) Stats() map[string]string {
	return n.raft.Stats()
}

// Failure returns the fatal storage error recorded on the node or FSM, if any.
func (n *Node) Failure() error {
	n.mu.RLock()
	err := n.fatalErr
	n.mu.RUnlock()
	if err != nil {
		return err
	}
	return n.fsm.Failure()
}

// LocalRaftAddr returns the bound TCP address of the Raft transport.
func (n *Node) LocalRaftAddr() string {
	return string(n.transport.LocalAddr())
}

// Close shuts down Raft, closes the TCP transport, and closes the BoltDB store.
// It is safe to call multiple times.
func (n *Node) Close() error {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return nil
	}
	n.closed = true
	n.mu.Unlock()

	var errs []error
	if n.raft != nil {
		if err := n.raft.Shutdown().Error(); err != nil {
			errs = append(errs, err)
		}
	}
	if n.transport != nil {
		if err := n.transport.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	if n.store != nil {
		if err := n.store.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (n *Node) markFatal(err error) {
	n.mu.Lock()
	if n.fatalErr == nil {
		n.fatalErr = err
	}
	n.mu.Unlock()
}

func (n *Node) unavailableErr() error {
	if err := n.Failure(); err != nil {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return ErrUnavailable
}

func (n *Node) lookupLeaderHTTP(leaderID, leaderRaftAddr string) string {
	if leaderID != "" {
		if m, ok := n.membersByID[leaderID]; ok {
			return m.HTTPAddr
		}
	}
	if leaderRaftAddr != "" {
		if m, ok := n.membersByRaft[leaderRaftAddr]; ok {
			return m.HTTPAddr
		}
		return leaderRaftAddr
	}
	return ""
}
