package consensus

import (
	"strconv"

	"github.com/hashicorp/raft"
)

// Status exposes node health, leadership, Raft log metrics, and KV applied
// watermarks separately so operators can distinguish internal Raft entries
// from application commands.
type Status struct {
	ID                string   `json:"id"`
	Role              string   `json:"role"`
	Term              uint64   `json:"term"`
	Leader            string   `json:"leader"`
	LeaderID          string   `json:"leader_id"`
	LeaderRaftAddr    string   `json:"leader_raft_addr"`
	HTTPAddr          string   `json:"http_addr"`
	RaftAddr          string   `json:"raft_addr"`
	ClusterID         string   `json:"cluster_id"`
	Members           []Member `json:"members"`
	Peers             []string `json:"peers"`
	Writable          bool     `json:"writable"`
	LastLogIndex      uint64   `json:"last_log_index"`
	LastLogTerm       uint64   `json:"last_log_term"`
	CommitIndex       uint64   `json:"commit_index"`
	RaftAppliedIndex  uint64   `json:"raft_applied_index"`
	KVAppliedIndex    uint64   `json:"kv_applied_index"`
	KVAppliedTerm     uint64   `json:"kv_applied_term"`
	LastSnapshotIndex uint64   `json:"last_snapshot_index"`
	LastSnapshotTerm  uint64   `json:"last_snapshot_term"`
	FSMPending        uint64   `json:"fsm_pending"`
	LastContact       string   `json:"last_contact"`
	Unavailable       bool     `json:"unavailable,omitempty"`
}

func parseStatUint64(stats map[string]string, key string) uint64 {
	raw, ok := stats[key]
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

// Status returns a snapshot of the node's current consensus and KV state.
func (n *Node) Status() Status {
	stats := n.raft.Stats()
	leaderAddr, leaderID := n.raft.LeaderWithID()
	state := n.raft.State()
	role := state.String()

	fatal := n.Failure()
	ready := n.Ready()
	if fatal != nil {
		role = "Unavailable"
	}

	kvIdx, kvTerm := n.kv.LastApplied()
	leaderHTTP := n.lookupLeaderHTTP(string(leaderID), string(leaderAddr))

	peers := make([]string, 0, len(n.members)-1)
	members := make([]Member, len(n.members))
	copy(members, n.members)
	for _, m := range n.members {
		if m.ID != n.cfg.NodeID {
			peers = append(peers, m.HTTPAddr)
		}
	}

	return Status{
		ID:                n.cfg.NodeID,
		Role:              role,
		Term:              parseStatUint64(stats, "term"),
		Leader:            leaderHTTP,
		LeaderID:          string(leaderID),
		LeaderRaftAddr:    string(leaderAddr),
		HTTPAddr:          n.cfg.HTTPAddr,
		RaftAddr:          n.cfg.RaftAddr,
		ClusterID:         n.clusterID,
		Members:           members,
		Peers:             peers,
		Writable:          ready && state == raft.Leader,
		LastLogIndex:      parseStatUint64(stats, "last_log_index"),
		LastLogTerm:       parseStatUint64(stats, "last_log_term"),
		CommitIndex:       parseStatUint64(stats, "commit_index"),
		RaftAppliedIndex:  parseStatUint64(stats, "applied_index"),
		KVAppliedIndex:    kvIdx,
		KVAppliedTerm:     kvTerm,
		LastSnapshotIndex: parseStatUint64(stats, "last_snapshot_index"),
		LastSnapshotTerm:  parseStatUint64(stats, "last_snapshot_term"),
		FSMPending:        parseStatUint64(stats, "fsm_pending"),
		LastContact:       stats["last_contact"],
		Unavailable:       fatal != nil,
	}
}
