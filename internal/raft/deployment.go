package raft

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
)

// Deployment lists each process's actual NODE_ID and PEERS, including an
// explicit empty PEERS for a one-voter deployment.
type Deployment []struct {
	ID    string  `json:"id"`
	Peers *string `json:"peers"`
}

// LoadDeployment reads and validates a JSON deployment manifest, returning a
// map from each voter's ID to its verified Membership.
func LoadDeployment(path string) (map[string]Membership, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rows Deployment
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&rows); err != nil {
		return nil, err
	}
	if decoder.Decode(new(any)) != io.EOF || len(rows) == 0 {
		return nil, errors.New("raft: expected one nonempty deployment array")
	}
	result := make(map[string]Membership)
	var voters []string
	for _, row := range rows {
		if row.Peers == nil {
			return nil, fmt.Errorf("raft: missing peers for %q", row.ID)
		}
		m, err := ParseMembership(row.ID, *row.Peers)
		if err != nil {
			return nil, err
		}
		if _, ok := result[m.ID]; ok {
			return nil, fmt.Errorf("raft: duplicate configuration for %q", m.ID)
		}
		if len(m.Voters) != len(rows) || voters != nil && !slices.Equal(voters, m.Voters) {
			return nil, fmt.Errorf("raft: inconsistent voter list for %q", m.ID)
		}
		voters = m.Voters
		result[m.ID] = m
	}
	return result, nil
}
