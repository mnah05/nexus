package raft

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
)

type Membership struct {
	ID        string   `json:"id"`
	Peers     []string `json:"peers"`
	ClusterID string   `json:"cluster_id"`
}

func validateAddress(address string) error {
	host, port, err := net.SplitHostPort(address)

	if err != nil || host == "" {
		return fmt.Errorf("invalid node address: %q", address)
	}

	number, err := strconv.Atoi(port)

	if err != nil || number < 1 || number > 65535 {
		return fmt.Errorf("invalid node port: %q", port)
	}

	return nil
}

// NewMembership constructs a static cluster configuration.
func NewMembership(id string, peers []string) (Membership, error) {
	if err := validateAddress(id); err != nil {
		return Membership{}, err
	}

	seen := map[string]bool{id: true}
	members := []string{id}

	for _, peer := range peers {
		if err := validateAddress(peer); err != nil {
			return Membership{}, err
		}

		if seen[peer] {
			return Membership{}, fmt.Errorf(
				"duplicate member: %s",
				peer,
			)
		}

		seen[peer] = true
		members = append(members, peer)
	}

	// Every node must derive the same cluster ID,
	// regardless of the ordering of its peers.
	sort.Strings(members)

	hash := sha256.Sum256(
		[]byte(strings.Join(members, ",")),
	)

	return Membership{
		ID:        id,
		Peers:     append([]string(nil), peers...),
		ClusterID: hex.EncodeToString(hash[:]),
	}, nil
}

// ParseMembership parses a comma-separated peer list.
func ParseMembership(id, raw string) (Membership, error) {
	var peers []string

	if strings.TrimSpace(raw) != "" {
		for _, peer := range strings.Split(raw, ",") {
			peers = append(peers, strings.TrimSpace(peer))
		}
	}

	return NewMembership(id, peers)
}

// LoadDeployment loads a static JSON deployment manifest.
// This simplified format is a JSON array of node addresses.
func LoadDeployment(path string) (map[string]Membership, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var addresses []string

	if err := json.Unmarshal(data, &addresses); err != nil {
		return nil, err
	}

	if len(addresses) == 0 {
		return nil, fmt.Errorf("empty deployment")
	}

	result := make(map[string]Membership)

	for i, id := range addresses {
		var peers []string

		for j, peer := range addresses {
			if i != j {
				peers = append(peers, peer)
			}
		}

		membership, err := NewMembership(id, peers)
		if err != nil {
			return nil, err
		}

		result[id] = membership
	}

	return result, nil
}

func (n *Node) majority() int {
	return (len(n.peers)+1)/2 + 1
}

func (n *Node) isMember(id string) bool {
	if id == n.id {
		return true
	}

	for _, peer := range n.peers {
		if peer == id {
			return true
		}
	}

	return false
}
