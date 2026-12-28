package consensus

import (
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

const (
	// DefaultApplyTimeout bounds how long Raft waits to enqueue/process Apply.
	DefaultApplyTimeout = 5 * time.Second
	// DefaultTransportTimeout is the TCP transport stream timeout.
	DefaultTransportTimeout = 10 * time.Second
	// DefaultMaxPool is the maximum pooled TCP connections per peer.
	DefaultMaxPool = 3
	// DefaultSnapshotRetain is the number of Raft snapshots retained on disk.
	DefaultSnapshotRetain = 2
)

// Config configures a Nexus HashiCorp Raft node.
type Config struct {
	NodeID        string
	HTTPAddr      string
	RaftAddr      string
	AdvertiseAddr string
	DataDir       string
	Bootstrap     bool
	Members       []Member

	// Optional HashiCorp Raft timing overrides (zero keeps library defaults).
	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	CommitTimeout      time.Duration
	LeaderLeaseTimeout time.Duration
	SnapshotInterval   time.Duration
	SnapshotThreshold  uint64

	SnapshotRetain   int
	ApplyTimeout     time.Duration
	MaxPool          int
	TransportTimeout time.Duration
	LogOutput        io.Writer
	LogLevel         string
}

func (c Config) withDefaults() Config {
	if c.AdvertiseAddr == "" {
		c.AdvertiseAddr = c.RaftAddr
	}
	if len(c.Members) == 0 && c.NodeID != "" && c.HTTPAddr != "" && c.RaftAddr != "" {
		c.Members = []Member{{
			ID:       c.NodeID,
			HTTPAddr: c.HTTPAddr,
			RaftAddr: c.RaftAddr,
		}}
	}
	if c.SnapshotRetain <= 0 {
		c.SnapshotRetain = DefaultSnapshotRetain
	}
	if c.ApplyTimeout <= 0 {
		c.ApplyTimeout = DefaultApplyTimeout
	}
	if c.MaxPool <= 0 {
		c.MaxPool = DefaultMaxPool
	}
	if c.TransportTimeout <= 0 {
		c.TransportTimeout = DefaultTransportTimeout
	}
	if c.LogOutput == nil {
		c.LogOutput = os.Stderr
	}
	if c.LogLevel == "" {
		c.LogLevel = "INFO"
	}
	return c
}

// Validate checks that required fields and member mappings are coherent.
func (c Config) Validate() error {
	if strings.TrimSpace(c.NodeID) == "" {
		return errors.New("consensus: NODE_ID cannot be empty")
	}
	if err := ValidateAddr(c.HTTPAddr); err != nil {
		return fmt.Errorf("HTTP_ADDR: %w", err)
	}
	if err := ValidateAddr(c.RaftAddr); err != nil {
		return fmt.Errorf("RAFT_ADDR: %w", err)
	}
	if c.AdvertiseAddr != "" {
		if err := ValidateAddr(c.AdvertiseAddr); err != nil {
			return fmt.Errorf("ADVERTISE_ADDR: %w", err)
		}
	}
	if strings.TrimSpace(c.DataDir) == "" {
		return errors.New("consensus: DATA_DIR cannot be empty")
	}
	if err := ValidateMembers(c.Members); err != nil {
		return err
	}
	self, ok := MemberByID(c.Members, c.NodeID)
	if !ok {
		return fmt.Errorf("consensus: local node %q not found in cluster members", c.NodeID)
	}
	if self.HTTPAddr != c.HTTPAddr {
		return fmt.Errorf("consensus: local HTTP_ADDR %q does not match member entry %q", c.HTTPAddr, self.HTTPAddr)
	}
	if self.RaftAddr != c.RaftAddr && self.RaftAddr != c.AdvertiseAddr {
		return fmt.Errorf("consensus: local RAFT_ADDR %q (advertise %q) does not match member entry %q", c.RaftAddr, c.AdvertiseAddr, self.RaftAddr)
	}
	return nil
}
