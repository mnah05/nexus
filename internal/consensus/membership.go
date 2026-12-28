package consensus

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/hashicorp/raft"
)

// Member maps a stable Raft node ID to its HTTP API address and Raft TCP address.
type Member struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"http_addr"`
	RaftAddr string `json:"raft_addr"`
}

// ValidateAddr ensures addr is a valid host:port with port in [1, 65535].
func ValidateAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || strings.TrimSpace(host) == "" {
		return fmt.Errorf("consensus: invalid address %q", addr)
	}
	num, err := strconv.Atoi(port)
	if err != nil || num < 1 || num > 65535 {
		return fmt.Errorf("consensus: invalid port in address %q", addr)
	}
	return nil
}

// ValidateMembers verifies that members is non-empty and all IDs, HTTP
// addresses, and Raft addresses are valid and unique.
func ValidateMembers(members []Member) error {
	if len(members) == 0 {
		return errors.New("consensus: cluster member list cannot be empty")
	}
	seenID := make(map[string]bool, len(members))
	seenHTTP := make(map[string]bool, len(members))
	seenRaft := make(map[string]bool, len(members))
	for _, m := range members {
		if strings.TrimSpace(m.ID) == "" {
			return errors.New("consensus: member ID cannot be empty")
		}
		if err := ValidateAddr(m.HTTPAddr); err != nil {
			return fmt.Errorf("member %q http_addr: %w", m.ID, err)
		}
		if err := ValidateAddr(m.RaftAddr); err != nil {
			return fmt.Errorf("member %q raft_addr: %w", m.ID, err)
		}
		if seenID[m.ID] {
			return fmt.Errorf("consensus: duplicate member ID %q", m.ID)
		}
		if seenHTTP[m.HTTPAddr] {
			return fmt.Errorf("consensus: duplicate member HTTP address %q", m.HTTPAddr)
		}
		if seenRaft[m.RaftAddr] {
			return fmt.Errorf("consensus: duplicate member Raft address %q", m.RaftAddr)
		}
		seenID[m.ID] = true
		seenHTTP[m.HTTPAddr] = true
		seenRaft[m.RaftAddr] = true
	}
	return nil
}

// ParseMembers parses a comma-separated list of members formatted as
// "id=http_addr@raft_addr", e.g.:
// "node1=127.0.0.1:8001@127.0.0.1:9001,node2=127.0.0.1:8002@127.0.0.1:9002".
func ParseMembers(raw string) ([]Member, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	members := make([]Member, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		id, addrs, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("consensus: invalid member entry %q (expected id=http_addr@raft_addr)", part)
		}
		httpAddr, raftAddr, ok := strings.Cut(addrs, "@")
		if !ok {
			return nil, fmt.Errorf("consensus: invalid member entry %q (expected id=http_addr@raft_addr)", part)
		}
		members = append(members, Member{
			ID:       strings.TrimSpace(id),
			HTTPAddr: strings.TrimSpace(httpAddr),
			RaftAddr: strings.TrimSpace(raftAddr),
		})
	}
	if err := ValidateMembers(members); err != nil {
		return nil, err
	}
	return members, nil
}

// LoadDeployment reads and validates a JSON deployment manifest containing an
// array of Member objects.
func LoadDeployment(path string) ([]Member, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var members []Member
	if err := json.Unmarshal(data, &members); err != nil {
		return nil, fmt.Errorf("consensus: parse deployment manifest: %w", err)
	}
	if err := ValidateMembers(members); err != nil {
		return nil, err
	}
	return members, nil
}

// ClusterID returns a deterministic identifier derived from the sorted member set.
func ClusterID(members []Member) string {
	entries := make([]string, len(members))
	for i, m := range members {
		entries[i] = m.ID + "=" + m.HTTPAddr + "@" + m.RaftAddr
	}
	slices.Sort(entries)
	sum := sha256.Sum256([]byte(strings.Join(entries, ",")))
	return hex.EncodeToString(sum[:])
}

// RaftConfiguration builds the static voter raft.Configuration for members.
func RaftConfiguration(members []Member) raft.Configuration {
	servers := make([]raft.Server, len(members))
	for i, m := range members {
		servers[i] = raft.Server{
			Suffrage: raft.Voter,
			ID:       raft.ServerID(m.ID),
			Address:  raft.ServerAddress(m.RaftAddr),
		}
	}
	return raft.Configuration{Servers: servers}
}

// MemberByID returns the matching Member for id.
func MemberByID(members []Member, id string) (Member, bool) {
	for _, m := range members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}

// FormatMembers encodes members into the "id=http_addr@raft_addr,..." string format.
func FormatMembers(members []Member) string {
	parts := make([]string, len(members))
	for i, m := range members {
		parts[i] = m.ID + "=" + m.HTTPAddr + "@" + m.RaftAddr
	}
	return strings.Join(parts, ",")
}
