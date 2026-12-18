package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// NodeTransport sends Raft RPCs to peers. Implemented over HTTP in production
// and in-memory in tests.
type NodeTransport interface {
	RequestVote(ctx context.Context, addr string, args VoteArgs) (VoteReply, error)
	AppendEntries(ctx context.Context, addr string, args AppendArgs) (AppendReply, error)
}

// MaxAppendBytes allows a 1 MiB value even after JSON escaping.
const MaxAppendBytes = 8 << 20

const (
	requestVotePath   = "/raft/request-vote"
	appendEntriesPath = "/raft/append-entries"
)

// httpTransport implements NodeTransport over HTTP/JSON. Each RPC is one POST
// whose body is the JSON-encoded args and whose response is the JSON-encoded reply.
type httpTransport struct {
	client *http.Client
}

// NewHTTPTransport returns a NodeTransport that talks to peers over HTTP.
func NewHTTPTransport(timeout time.Duration) NodeTransport {
	return &httpTransport{client: &http.Client{
		Timeout: timeout,
		// Never forward replicated data to a redirect target.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// RequestVote asks a peer for its vote.
func (t *httpTransport) RequestVote(ctx context.Context, addr string, args VoteArgs) (VoteReply, error) {
	var reply VoteReply
	if err := t.post(ctx, addr, requestVotePath, args, &reply); err != nil {
		return VoteReply{}, err
	}
	return reply, nil
}

// Keep each replication attempt within one HTTP batch so successful
// prefixes advance peer progress before the next RPC deadline starts.
func batchSize(entries []Entry) int {
	count, size := 0, 0
	for _, e := range entries {
		size += len(e.Key) + len(e.Val)
		if count > 0 && (size > 1<<20 || count >= 128) {
			break
		}
		count++
	}
	return count
}

// AppendEntries sends a heartbeat or a batch of log entries to a peer.
func (t *httpTransport) AppendEntries(ctx context.Context, addr string, args AppendArgs) (AppendReply, error) {
	// Split pending suffixes so a long outage cannot produce an unbounded
	// request. Only the last successful batch acknowledges the proposal.
	for {
		count := batchSize(args.Entries)
		batch := args
		batch.Entries = args.Entries[:count]
		var reply AppendReply
		if err := t.post(ctx, addr, appendEntriesPath, batch, &reply); err != nil {
			return AppendReply{}, err
		}
		if !reply.Success || reply.Term != args.Term || count == len(args.Entries) {
			return reply, nil
		}
		last := batch.Entries[count-1]
		args.PrevLogIndex, args.PrevLogTerm = last.Idx, uint64(last.Term)
		args.Entries = args.Entries[count:]
	}
}

// post marshals args as JSON, POSTs it to addr+path, and decodes the response
// into out. A missing scheme defaults to http://.
func (t *httpTransport) post(ctx context.Context, addr, path string, args, out any) error {
	data, err := json.Marshal(args)
	if err != nil {
		return err
	}

	target := addr
	if !strings.HasPrefix(target, "http://") && !strings.HasPrefix(target, "https://") {
		target = "http://" + target
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target+path, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("raft: %s %s returned HTTP %d", addr, path, resp.StatusCode)
	}

	if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(out); err != nil {
		return fmt.Errorf("raft: decode %s response: %w", path, err)
	}
	return nil
}
