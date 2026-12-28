package internal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mnah/nexus/internal/consensus"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func newTestRouter(t *testing.T) (http.Handler, *KV, *consensus.Node) {
	t.Helper()
	dataDir := t.TempDir()
	kv, err := NewKVForRecovery(filepath.Join(dataDir, "kv.db"))
	if err != nil {
		t.Fatalf("NewKVForRecovery: %v", err)
	}
	raftAddr := freeTCPAddr(t)
	httpAddr := freeTCPAddr(t)
	cfg := consensus.Config{
		NodeID:             "node1",
		HTTPAddr:           httpAddr,
		RaftAddr:           raftAddr,
		DataDir:            dataDir,
		Bootstrap:          true,
		HeartbeatTimeout:   50 * time.Millisecond,
		ElectionTimeout:    50 * time.Millisecond,
		CommitTimeout:      10 * time.Millisecond,
		LeaderLeaseTimeout: 50 * time.Millisecond,
		LogOutput:          io.Discard,
	}
	rn, err := consensus.OpenNode(cfg, kv)
	if err != nil {
		_ = kv.Close()
		t.Fatalf("OpenNode: %v", err)
	}
	t.Cleanup(func() {
		_ = rn.Close()
		_ = kv.Close()
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rn.IsLeader() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !rn.IsLeader() {
		t.Fatalf("single node did not become leader, status=%+v", rn.Status())
	}
	return NewRouter(kv, rn), kv, rn
}

func TestHasLoneSurrogate(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want bool
	}{
		{"plain", `{"k":"hello"}`, false},
		{"valid pair", `{"k":"\uD83D\uDE00"}`, false},
		{"escaped backslash", `{"k":"\\uD800"}`, false},
		{"lone high", `{"k":"\uD800"}`, true},
		{"lone low", `{"k":"\uDC00"}`, true},
		{"high then non-low", `{"k":"\uD800\u0041"}`, true},
		{"high then plain", `{"k":"\uD800abc"}`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasLoneSurrogate([]byte(tc.in)); got != tc.want {
				t.Fatalf("HasLoneSurrogate(%s) = %v, want %v", tc.in, got, tc.want)
			}
		})
	}
}

func TestRemovedCustomRaftRPCEndpoints(t *testing.T) {
	router, _, _ := newTestRouter(t)
	for _, path := range []string{"/raft/request-vote", "/raft/append-entries"} {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s returned status %d, want 404/405", path, rec.Code)
		}
	}
}

func TestHTTPSetGetListDelStatusMetrics(t *testing.T) {
	router, _, _ := newTestRouter(t)

	// SET
	setReq := httptest.NewRequest(http.MethodPost, "/set", strings.NewReader(`{"key":"name","val":"nauman"}`))
	setReq.Header.Set("Content-Type", "application/json")
	setRec := httptest.NewRecorder()
	router.ServeHTTP(setRec, setReq)
	if setRec.Code != http.StatusOK {
		t.Fatalf("POST /set status = %d, body = %s", setRec.Code, setRec.Body.String())
	}

	// GET
	getReq := httptest.NewRequest(http.MethodGet, "/get?key=name", nil)
	getRec := httptest.NewRecorder()
	router.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK || !strings.Contains(getRec.Body.String(), `"nauman"`) {
		t.Fatalf("GET /get status = %d, body = %s", getRec.Code, getRec.Body.String())
	}

	// /raft/status contains new fields (including separate raft_applied_index and kv_applied_index)
	stReq := httptest.NewRequest(http.MethodGet, "/raft/status", nil)
	stRec := httptest.NewRecorder()
	router.ServeHTTP(stRec, stReq)
	if stRec.Code != http.StatusOK {
		t.Fatalf("GET /raft/status status = %d", stRec.Code)
	}
	var st consensus.Status
	if err := json.Unmarshal(stRec.Body.Bytes(), &st); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	if !st.Writable || st.Role != "Leader" || st.KVAppliedIndex == 0 || st.RaftAppliedIndex < st.KVAppliedIndex {
		t.Fatalf("unexpected status: %+v", st)
	}

	// /metrics includes raft section
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	router.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK || !strings.Contains(mRec.Body.String(), `"raft"`) {
		t.Fatalf("GET /metrics status = %d, body = %s", mRec.Code, mRec.Body.String())
	}

	// DEL
	delReq := httptest.NewRequest(http.MethodPost, "/del", strings.NewReader(`{"key":"name"}`))
	delReq.Header.Set("Content-Type", "application/json")
	delRec := httptest.NewRecorder()
	router.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("POST /del status = %d, body = %s", delRec.Code, delRec.Body.String())
	}

	// GET missing returns 404
	missRec := httptest.NewRecorder()
	router.ServeHTTP(missRec, httptest.NewRequest(http.MethodGet, "/get?key=name", nil))
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("GET deleted key status = %d, want 404", missRec.Code)
	}
}

func TestConfigSnapshotOverflowAndBackup(t *testing.T) {
	router, kv, _ := newTestRouter(t)

	overflow := int64(math.MaxInt64/int64(time.Second)) + 1
	body := fmt.Sprintf(`{"interval_secs":%d}`, overflow)
	req := httptest.NewRequest(http.MethodPost, "/config/snapshot", strings.NewReader(body))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("overflow interval_secs status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}

	req2 := httptest.NewRequest(http.MethodPost, "/config/snapshot", bytes.NewReader([]byte(`{"interval_secs":0}`)))
	rec2 := httptest.NewRecorder()
	router.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK || kv.Interval() != 0 {
		t.Fatalf("disable snapshot interval failed: code=%d interval=%v", rec2.Code, kv.Interval())
	}

	snapRec := httptest.NewRecorder()
	router.ServeHTTP(snapRec, httptest.NewRequest(http.MethodPost, "/snapshot", nil))
	if snapRec.Code != http.StatusOK {
		t.Fatalf("POST /snapshot status = %d, body = %s", snapRec.Code, snapRec.Body.String())
	}
}

func TestStorageFailureReturns503(t *testing.T) {
	router, kv, _ := newTestRouter(t)
	kv.MarkUnavailable(io.ErrClosedPipe)

	for _, path := range []string{"/healthz", "/readyz", "/get?key=a", "/list"} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("GET %s after storage failure = %d, want 503", path, rec.Code)
		}
	}
}
