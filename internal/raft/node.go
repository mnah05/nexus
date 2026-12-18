package raft

import (
	"log/slog"
	"slices"
	"time"
)

// Status is a point-in-time snapshot of a Raft node's state.
type Status struct {
	ID                                                string
	Role                                              Role
	Term                                              uint64
	LeaderID                                          string
	Peers                                             []string
	ClusterID                                         string
	LastIndex, CommitIndex, AppliedIndex, AppliedTerm uint64
	Writable                                          bool
}

// Run starts the node's single timer and asynchronous commit worker once.
func (n *Node) Run() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.running || !n.Ready() {
		return
	}
	n.running = true
	n.resetDeadline()
	n.wg.Go(n.run)
	n.wg.Go(n.advanceCommit)
}

func (n *Node) failLocked(err error) error {
	n.role, n.leaderID = Follower, ""
	n.cancel(err)
	clear(n.waiters)
	slog.Error("Raft stopped, restart required", "node", n.membership.ID, "term", n.currentTerm, "commit", n.commitIndex, "applied", n.lastApplied, "error", err)
	return err
}

// Status returns a point-in-time snapshot of the node's consensus state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	recent := 1
	for _, contact := range n.contact {
		if time.Since(contact) < n.ElectionMaxTime {
			recent++
		}
	}
	writable := n.Ready() && !n.draining && n.role == Leader && n.log[n.lastApplied].Term == n.currentTerm && recent >= n.membership.quorum()
	return Status{
		ID: n.membership.ID, Peers: slices.Clone(n.membership.Peers), ClusterID: n.membership.ClusterID,
		Role: n.role, LeaderID: n.leaderID, Term: n.currentTerm, LastIndex: n.lastIndex(), CommitIndex: n.commitIndex,
		AppliedIndex: n.lastApplied, AppliedTerm: n.log[n.lastApplied].Term, Writable: writable,
	}
}

// Ready reports whether the node has not been stopped or failed.
func (n *Node) Ready() bool { return n.ctx.Err() == nil }

// Drain rejects new client proposals while allowing in-flight shutdown to proceed.
func (n *Node) Drain() {
	n.mu.Lock()
	n.draining = true
	n.mu.Unlock()
}

// Close stops all background loops, waits for in-flight RPCs, and closes storage.
func (n *Node) Close() {
	n.mu.Lock()
	n.cancel(nil)
	n.role, n.leaderID = Follower, ""
	clear(n.waiters)
	n.mu.Unlock()
	n.wg.Wait()
	// Also wait for an inbound RPC that is already persisting state.
	n.serial.Lock()
	defer n.serial.Unlock()
	if n.storage != nil {
		if err := n.storage.Close(); err != nil {
			slog.Error("closing Raft log", "error", err)
		}
		n.storage = nil
	}
}
