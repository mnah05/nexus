// Package consensus wraps HashiCorp Raft for Nexus, exposing command
// serialization, cluster membership, FSM/snapshot integration, and status
// reporting without coupling to the concrete bbolt storage implementation.
package consensus

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"
)

const (
	// OpSet stores or overwrites a key-value pair.
	OpSet = "SET"
	// OpDel removes a key if present.
	OpDel = "DEL"
)

// Command is the deterministic application mutation replicated through Raft.
// Raft assigns the log index and term automatically.
type Command struct {
	Op    string `json:"op"`
	Key   string `json:"key"`
	Value string `json:"value,omitempty"`
}

// Validate checks structural validity of the command.
func (c Command) Validate() error {
	switch c.Op {
	case OpSet:
		if c.Key == "" {
			return errors.New("consensus: SET command requires non-empty key")
		}
		return nil
	case OpDel:
		if c.Key == "" {
			return errors.New("consensus: DEL command requires non-empty key")
		}
		if c.Value != "" {
			return errors.New("consensus: DEL command must not include a value")
		}
		return nil
	default:
		return fmt.Errorf("consensus: unsupported command op %q", c.Op)
	}
}

// MarshalCommand validates and JSON-encodes a Command for Raft log storage.
func MarshalCommand(cmd Command) ([]byte, error) {
	if err := cmd.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(cmd)
}

// UnmarshalCommand strictly decodes and validates a JSON-encoded Command.
func UnmarshalCommand(data []byte) (Command, error) {
	if !utf8.Valid(data) {
		return Command{}, errors.New("consensus: command contains invalid UTF-8")
	}
	var cmd Command
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cmd); err != nil {
		return Command{}, fmt.Errorf("consensus: decode command: %w", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Command{}, errors.New("consensus: command contains trailing data")
	}
	if err := cmd.Validate(); err != nil {
		return Command{}, err
	}
	return cmd, nil
}
