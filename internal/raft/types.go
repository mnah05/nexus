package raft

import "errors"

var (
	ErrNotLeader = errors.New("raft: not leader")
	ErrNoQuorum  = errors.New("raft: quorum unavailable")
)

// Role represents the current responsibility of a node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Operations supported by the replicated log.
type OpType string

const (
	OpSet  OpType = "SET"
	OpDel  OpType = "DEL"
	OpNoop OpType = "NOOP"
)

// Entry represents a single command in the Raft log.
type Entry struct {
	Idx  uint64
	Term uint64
	Op   OpType
	Key  string
	Val  string
}

// Request sent by a candidate during an election.
type VoteArgs struct {
	ClusterID    string `json:"cluster_id"`
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
}

// Response returned by a node receiving a vote request.
type VoteReply struct {
	ClusterID   string `json:"cluster_id"`
	VoterID     string `json:"voter_id"`
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// Request sent by a leader to replicate entries.
// An empty Entries slice acts as a heartbeat.
type AppendArgs struct {
	ClusterID    string  `json:"cluster_id"`
	Term         uint64  `json:"term"`
	LeaderID     string  `json:"leader_id"`
	PrevLogIndex uint64  `json:"prev_log_index"`
	PrevLogTerm  uint64  `json:"prev_log_term"`
	Entries      []Entry `json:"entries,omitempty"`
	LeaderCommit uint64  `json:"leader_commit"`
}

// Response returned by a follower after AppendEntries.
type AppendReply struct {
	ClusterID string `json:"cluster_id"`
	VoterID   string `json:"voter_id"`
	Term      uint64 `json:"term"`
	Success   bool   `json:"success"`
}
