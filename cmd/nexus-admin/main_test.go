//go:build legacy

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

func put(t *testing.T, path string, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestStandaloneMigration(t *testing.T) {
	dir := t.TempDir()
	src, dst, file := filepath.Join(dir, "legacy"), filepath.Join(dir, "target"), filepath.Join(dir, "keys.json")
	snapshot := `{"last_idx":2,"entries":{"removed":"gone","empty":""}}`
	wal := "2,SET,0,empty,\n3,DEL,0,removed,\n4,SET,0,\"a,b\",\"line1\nline2,\"\"quoted\"\"\"\n"
	put(t, src+".snap", snapshot)
	put(t, src, wal)
	var out bytes.Buffer
	if err := run([]string{"export", src}, &out); err != nil {
		t.Fatal(err)
	}
	put(t, file, out.String())
	var got map[string]string
	if json.Unmarshal(out.Bytes(), &got) != nil || !maps.Equal(got, map[string]string{"empty": "", "a,b": "line1\nline2,\"quoted\""}) {
		t.Fatal(out.String())
	}
	for round := range 2 {
		kv, err := internal.NewKV(dst)
		if err != nil {
			t.Fatal(err)
		}
		n, err := raft.OpenNode(t.Context(), "local:8", nil, kv, nil, dst+".raft")
		if err != nil {
			t.Fatal(err)
		}
		n.ElectionMinTime, n.ElectionMaxTime = time.Millisecond, 2*time.Millisecond
		n.Run()
		srv := httptest.NewServer(internal.NewRouter(kv, n))
		until := time.Now().Add(3 * time.Second)
		for !n.Status().Writable {
			if time.Now().After(until) {
				t.Fatal(n.Status())
			}
			time.Sleep(time.Millisecond)
		}
		if round == 0 {
			if err := run([]string{"import", srv.URL, file}, io.Discard); err != nil {
				t.Fatal(err)
			}
			if err := run([]string{"import", srv.URL, file}, io.Discard); err == nil {
				t.Fatal("overwrote existing cluster")
			}
			if err := kv.Snapshot(); err != nil {
				t.Fatal(err)
			}
		}
		if err := run([]string{"verify", srv.URL, file}, io.Discard); err != nil {
			t.Fatal(err)
		}
		if kv.LastIdx() != uint64(3+round) || kv.LastTerm() != uint64(1+round) {
			t.Fatal(n.Status())
		}
		srv.Close()
		n.Close()
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for path, want := range map[string]string{src: wal, src + ".snap": snapshot} {
		if data, err := os.ReadFile(path); err != nil || string(data) != want {
			t.Fatal("source changed", path)
		}
	}
}

func record(data string) string {
	return fmt.Sprintf("%08x %s\n", crc32.ChecksumIEEE([]byte(data)), data)
}

func TestOfflineRaftUpgrade(t *testing.T) {
	dir := t.TempDir()
	src, dest, config := filepath.Join(dir, "old"), filepath.Join(dir, "new"), filepath.Join(dir, "members.json")
	put(t, src+".snap", `{"last_idx":1,"entries":{"a":"one"}}`)
	put(t, src, "2,SET,5,b,two\n")
	meta := record(`{"NodeID":"a:1","CurrentTerm":7,"VotedFor":"b:2","CommitIndex":3}`)
	put(t, src+".raft", meta)
	log := record(`{"Idx":1,"Term":4,"Op":"SET","Key":"a","Val":"one"}`) + record(`{"Idx":2,"Term":5,"Op":"SET","Key":"b","Val":"two"}`) + record(`{"Idx":3,"Term":6,"Op":"DEL","Key":"b"}`) + record(`{"Idx":4,"Term":7,"Op":"DEL","Key":"a"}`)
	put(t, src+".raft.log", log)
	for _, bad := range []string{`[]`, `[{"id":"a:1"}]`, `[{"id":"a:1","peers":"b:2,c:3"}]`, `[{"id":"a:1","peers":"b:2,c:3"},{"id":"b:2","peers":"a:1,c:3"},{"id":"c:3","peers":"b:2,x:4"}]`} {
		put(t, config, bad)
		if err := run([]string{"check", config}, io.Discard); err == nil {
			t.Fatal("accepted ambiguous configuration")
		}
	}
	put(t, config, `[{"id":"a:1","peers":"b:2,c:3"},{"id":"b:2","peers":"a:1,c:3"},{"id":"c:3","peers":"b:2,a:1"}]`)
	if err := run([]string{"check", config}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"upgrade", config, "a:1", src, dest}, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"upgrade", config, "a:1", src, dest}, io.Discard); err == nil {
		t.Fatal("reused destination")
	}
	dst := filepath.Join(dest, "wal.log")
	kv, err := internal.NewKV(dst)
	if err != nil {
		t.Fatal(err)
	}
	defer kv.Close()
	if kv.LastIdx() != 2 || kv.LastTerm() != 5 {
		t.Fatal("watermark not recovered")
	}
	n, err := raft.OpenNode(t.Context(), "a:1", []string{"c:3", "b:2"}, kv, raft.NewHTTPTransport(time.Second), dst+".raft")
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	st := n.Status()
	if st.Term != 7 || st.LastIndex != 4 || st.CommitIndex != 3 || st.AppliedTerm != 6 || !maps.Equal(kv.List(), map[string]string{"a": "one"}) {
		t.Fatal(st, kv.List())
	}
	if r, err := n.RequestVote(t.Context(), raft.VoteArgs{ClusterID: st.ClusterID, Term: 7, CandidateID: "c:3", LastLogIndex: 4, LastLogTerm: 7}); err != nil || r.VoteGranted {
		t.Fatal("lost vote", r, err)
	}
	for path, want := range map[string]string{src + ".raft": meta, src + ".raft.log": log} {
		if raw, err := os.ReadFile(path); err != nil || string(raw) != want {
			t.Fatal("legacy backup changed")
		}
	}
}
