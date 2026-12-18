package raft

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestHTTPAppendRequiresEveryBatch(t *testing.T) {
	requests := make(chan AppendArgs, 3)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var a AppendArgs
		if err := json.NewDecoder(r.Body).Decode(&a); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		requests <- a
		json.NewEncoder(w).Encode(AppendReply{Term: a.Term, Success: a.PrevLogIndex == 0})
	}))
	defer s.Close()
	args := AppendArgs{Term: 2, LeaderID: "a"}
	for i := 1; i <= 129; i++ {
		args.Entries = append(args.Entries, WALEntry{Idx: uint64(i), Term: 1, Op: OpDel, Key: "x"})
	}
	reply, err := NewHTTPTransport(time.Second).AppendEntries(t.Context(), s.URL, args)
	if err != nil || reply.Success || len(requests) != 2 {
		t.Fatal(reply, err, len(requests))
	}
	first, second := <-requests, <-requests
	if len(first.Entries) != 128 || second.PrevLogIndex != 128 || second.PrevLogTerm != 1 || len(second.Entries) != 1 || second.Entries[0].Idx != 129 {
		t.Fatal("wrong batch boundary")
	}
}
