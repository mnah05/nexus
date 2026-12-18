//go:build legacy

package main

import (
	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

func upgradeLegacy(src, dest string, m raft.Membership) error {
	return internal.UpgradeLegacy(src, dest, m)
}
