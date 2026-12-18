//go:build !legacy

package main

import (
	"errors"

	"mnah/nexus/internal/raft"
)

func upgradeLegacy(_, _ string, _ raft.Membership) error {
	return errors.New("legacy upgrade is not supported in this build")
}
