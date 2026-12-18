//go:build legacy

package internal

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func TestHTTPFollowerCatchesUpAndRestarts(t *testing.T) {
	dir := t.TempDir()
	var servers [3]*httptest.Server
	var ids [3]string
	var nodes [3]*raft.Node
	var stores [3]*KV
	var offline atomic.Bool
	offline.Store(true)
	for i := range servers {
		servers[i] = httptest.NewUnstartedServer(nil)
		ids[i] = servers[i].Listener.Addr().String()
	}
	open := func(i int) {
		t.Helper()
		path := filepath.Join(dir, ids[i]+".wal")
		kv, err := NewKV(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { kv.Close() })
		n, err := raft.OpenNode(t.Context(), ids[i], []string{ids[(i+1)%3], ids[(i+2)%3]}, kv, raft.NewHTTPTransport(time.Second), path+".raft")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Close)
		n.HeartbeatInterval = 20 * time.Millisecond
		nodes[i], stores[i] = n, kv
	}
	for i, s := range servers {
		open(i)
		router := NewRouter(stores[i], nodes[i])
		s.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if i == 2 && offline.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			router.ServeHTTP(w, r)
		})
		s.Start()
		t.Cleanup(s.Close)
	}
	// Only A campaigns so the test controls which node is disconnected.
	nodes[0].ElectionMinTime = 50 * time.Millisecond
	nodes[0].ElectionMaxTime = 60 * time.Millisecond
	nodes[0].Run()
	wait := func(ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatal("cluster did not converge")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait(func() bool { return nodes[0].Status().Role == raft.Leader })
	resp, err := http.Post(servers[0].URL+"/set", "application/json", strings.NewReader(`{"key":"color","val":"blue"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatal(resp.Status)
	}
	if _, ok := stores[2].Get("color"); ok {
		t.Fatal("offline node received write")
	}
	offline.Store(false)
	wait(func() bool { v, _ := stores[2].Get("color"); return v == "blue" })
	nodes[0].Close()
	servers[2].Close()
	nodes[2].Close()
	if err := stores[2].Close(); err != nil {
		t.Fatal(err)
	}
	open(2)
	if v, _ := stores[2].Get("color"); v != "blue" || stores[2].NextIdx() != 3 {
		t.Fatal("repair was not durable")
	}
}
