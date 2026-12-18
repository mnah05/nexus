package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const (
	DefaultRequestTimeout = 150 * time.Millisecond
	MaxAppendBytes        = 8 * 1024 * 1024
)

// NodeTransport defines communication between Raft nodes.
type NodeTransport interface {
	RequestVote(
		ctx context.Context,
		peer string,
		args VoteArgs,
	) (VoteReply, error)

	AppendEntries(
		ctx context.Context,
		peer string,
		args AppendArgs,
	) (AppendReply, error)
}

// HTTPTransport implements NodeTransport using HTTP and JSON.
type HTTPTransport struct {
	client *http.Client
}

func NewHTTPTransport(timeout time.Duration) *HTTPTransport {
	if timeout <= 0 {
		timeout = DefaultRequestTimeout
	}

	return &HTTPTransport{
		client: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(
				req *http.Request,
				via []*http.Request,
			) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// post is a common helper for sending Raft RPCs.
func (t *HTTPTransport) post(
	ctx context.Context,
	peer string,
	path string,
	args any,
	reply any,
) error {
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}

	url := "http://" + peer + path

	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		url,
		bytes.NewReader(body),
	)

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
		return fmt.Errorf(
			"raft RPC to %s failed: HTTP %d",
			peer,
			resp.StatusCode,
		)
	}

	return json.NewDecoder(resp.Body).Decode(reply)
}

func (t *HTTPTransport) RequestVote(
	ctx context.Context,
	peer string,
	args VoteArgs,
) (VoteReply, error) {
	var reply VoteReply

	err := t.post(
		ctx,
		peer,
		"/raft/request-vote",
		args,
		&reply,
	)

	return reply, err
}

func (t *HTTPTransport) AppendEntries(
	ctx context.Context,
	peer string,
	args AppendArgs,
) (AppendReply, error) {
	var reply AppendReply

	err := t.post(
		ctx,
		peer,
		"/raft/append-entries",
		args,
		&reply,
	)

	return reply, err
}
