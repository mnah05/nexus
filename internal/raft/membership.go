package raft

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
)

var errMembership = errors.New("raft: wrong cluster or sender")

// Membership is fixed for a data directory. The digest detects configuration
// mistakes on the wire. It does not authenticate a peer.
type Membership struct {
	ID        string
	Peers     []string
	Voters    []string
	ClusterID string
}

// ParseMembership parses a node ID and comma-separated peer list into a
// validated Membership.
func ParseMembership(id, raw string) (Membership, error) {
	var peers []string
	if raw != "" {
		for _, p := range strings.Split(raw, ",") {
			peers = append(peers, strings.TrimSpace(p))
		}
	}
	return NewMembership(strings.TrimSpace(id), peers)
}

// NewMembership validates that id and peers form an odd-sized cluster of
// unique canonical host:port addresses and computes the ClusterID digest.
func NewMembership(id string, peers []string) (Membership, error) {
	voters := append([]string{id}, peers...)
	slices.Sort(voters)
	for i, v := range voters {
		if !validAddress(v) {
			return Membership{}, fmt.Errorf("raft: invalid voter %q (expected canonical host:port)", v)
		}
		if i > 0 && voters[i-1] == v {
			return Membership{}, fmt.Errorf("raft: repeated voter %q", v)
		}
	}
	if len(voters)%2 == 0 {
		return Membership{}, errors.New("raft: expected an odd number of voters including self")
	}
	digest := sha256.Sum256([]byte(strings.Join(voters, ",")))
	return Membership{ID: id, Peers: slices.DeleteFunc(slices.Clone(voters), func(v string) bool { return v == id }), Voters: voters, ClusterID: fmt.Sprintf("%x", digest)}, nil
}

func validAddress(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	p, e := strconv.ParseUint(port, 10, 16)
	if err != nil || e != nil || p == 0 || strconv.FormatUint(p, 10) != port || host == "" || addr != net.JoinHostPort(host, port) {
		return false
	}
	if ip, e := netip.ParseAddr(host); e == nil {
		return ip.String() == host && !ip.IsUnspecified() && !ip.IsMulticast() && !ip.Is4In6() && ip.Zone() == ""
	}
	if len(host) > 253 || strings.Trim(host, "0123456789.") == "" {
		return false
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, r := range label {
			if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-') {
				return false
			}
		}
	}
	return true
}

func (m Membership) quorum() int { return len(m.Voters)/2 + 1 }
func (m Membership) accepts(peer, cluster string) bool {
	_, ok := slices.BinarySearch(m.Peers, peer)
	return ok && cluster == m.ClusterID
}
