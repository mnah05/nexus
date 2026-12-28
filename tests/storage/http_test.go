package internal

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

func newTestRouter(t *testing.T) (http.Handler, *KV, *raft.Node) {
	t.Helper()
	basePath := filepath.Join(t.TempDir(), "test.db")
	kv, err := NewKV(basePath)
	if err != nil {
		t.Fatalf("NewKV: %v", err)
	}
	m, err := raft.NewMembership("127.0.0.1:18080", nil)
	if err != nil {
		kv.Close()
		t.Fatalf("NewMembership: %v", err)
	}
	cfg := raft.Config{
		ID:        m.ID,
		ClusterID: m.ClusterID,
		Peers:     m.Peers,
		StatePath: basePath + ".raft",
	}
	rn, err := raft.OpenNode(cfg, kv, raft.NewHTTPTransport(raft.DefaultRequestTimeout))
	if err != nil {
		kv.Close()
		t.Fatalf("OpenNode: %v", err)
	}
	t.Cleanup(func() {
		rn.Close()
		_ = kv.Close()
	})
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

func TestDecodeStrictJSON(t *testing.T) {
	var dst struct {
		Key string `json:"key"`
	}
	cases := []struct {
		name string
		body string
	}{
		{"trailing garbage", `{"key":"a"} garbage`},
		{"second object", `{"key":"a"}{"key":"b"}`},
		{"unknown field", `{"key":"a","extra":1}`},
		{"lone surrogate", `{"key":"\uD800"}`},
		{"invalid utf8", "{\"key\":\"\xff\"}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/set", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			if err := decodeStrictJSON(rec, req, maxSmallBodyBytes, &dst); err == nil {
				t.Fatalf("expected error for %s", tc.body)
			}
		})
	}
}

func TestConfigSnapshotOverflowAndStatus(t *testing.T) {
	router, kv, rn := newTestRouter(t)
	rn.Start()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rn.Status().Role == raft.Leader {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rn.Status().Role != raft.Leader {
		t.Fatalf("single node did not become leader, status=%+v", rn.Status())
	}

	overflow := int64(math.MaxInt64/int64(time.Second)) + 1
	body := fmt.Sprintf(`{"interval_secs":%d}`, overflow)
	req := httptest.NewRequest(http.MethodPost, "/config/snapshot", strings.NewReader(body))
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("overflow interval_secs status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}

	// Trailing garbage rejected.
	req = httptest.NewRequest(http.MethodPost, "/config/snapshot", strings.NewReader(`{"interval_secs":10} extra`))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("trailing garbage status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}

	// Closing KV makes /config/snapshot, /snapshot, /get, and /list return 503.
	if err := kv.Close(); err != nil {
		t.Fatalf("kv.Close: %v", err)
	}

	for _, tc := range []struct {
		method string
		target string
		body   string
	}{
		{http.MethodPost, "/config/snapshot", `{"interval_secs":10}`},
		{http.MethodPost, "/snapshot", ``},
		{http.MethodGet, "/get?key=foo", ``},
		{http.MethodGet, "/list", ``},
	} {
		req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s after close status = %d, want 503; body=%s", tc.method, tc.target, rec.Code, rec.Body.String())
		}
	}
}

func TestGlobalMetricsExcludesFailedRequests(t *testing.T) {
	router, _, _ := newTestRouter(t)

	getsBefore := GlobalMetrics.opGets.Load()
	setsBefore := GlobalMetrics.opSets.Load()
	delsBefore := GlobalMetrics.opDels.Load()
	snapsBefore := GlobalMetrics.opSnapshots.Load()

	// Invalid /get key.
	req := httptest.NewRequest(http.MethodGet, "/get?key=", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid /get status = %d, want 400", rec.Code)
	}

	// Invalid /set payload (missing val).
	req = httptest.NewRequest(http.MethodPost, "/set", strings.NewReader(`{"key":"k"}`))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid /set status = %d, want 400", rec.Code)
	}

	// /del before leader election fails with 503.
	req = httptest.NewRequest(http.MethodPost, "/del", strings.NewReader(`{"key":"k"}`))
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/del without leader status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}

	// /snapshot before leader election fails with 503.
	req = httptest.NewRequest(http.MethodPost, "/snapshot", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/snapshot without leader status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}

	if got := GlobalMetrics.opGets.Load(); got != getsBefore {
		t.Fatalf("opGets incremented on failed request: %d -> %d", getsBefore, got)
	}
	if got := GlobalMetrics.opSets.Load(); got != setsBefore {
		t.Fatalf("opSets incremented on failed request: %d -> %d", setsBefore, got)
	}
	if got := GlobalMetrics.opDels.Load(); got != delsBefore {
		t.Fatalf("opDels incremented on failed request: %d -> %d", delsBefore, got)
	}
	if got := GlobalMetrics.opSnapshots.Load(); got != snapsBefore {
		t.Fatalf("opSnapshots incremented on failed request: %d -> %d", snapsBefore, got)
	}
}

func TestBboltLimits(t *testing.T) {
	if MaxKeyLength > bolt.MaxKeySize {
		t.Fatalf("MaxKeyLength (%d) exceeds bolt.MaxKeySize (%d)", MaxKeyLength, bolt.MaxKeySize)
	}
	if MaxValLength > bolt.MaxValueSize {
		t.Fatalf("MaxValLength (%d) exceeds bolt.MaxValueSize (%d)", MaxValLength, bolt.MaxValueSize)
	}
}

func newTestClusterRouter(t *testing.T, peer string) (http.Handler, *KV, *raft.Node) {
	t.Helper()
	basePath := filepath.Join(t.TempDir(), "test.db")
	kv, err := NewKV(basePath)
	if err != nil {
		t.Fatalf("NewKV: %v", err)
	}
	var peers []string
	if peer != "" {
		peers = []string{peer}
	}
	m, err := raft.NewMembership("127.0.0.1:18080", peers)
	if err != nil {
		kv.Close()
		t.Fatalf("NewMembership: %v", err)
	}
	cfg := raft.Config{
		ID:        m.ID,
		ClusterID: m.ClusterID,
		Peers:     m.Peers,
		StatePath: basePath + ".raft",
	}
	rn, err := raft.OpenNode(cfg, kv, raft.NewHTTPTransport(raft.DefaultRequestTimeout))
	if err != nil {
		kv.Close()
		t.Fatalf("OpenNode: %v", err)
	}
	t.Cleanup(func() {
		rn.Close()
		_ = kv.Close()
	})
	return NewRouter(kv, rn), kv, rn
}

func TestAppendEntriesRejectsUnstoreableEntries(t *testing.T) {
	const leaderID = "127.0.0.1:18081"
	router, _, rn := newTestClusterRouter(t, leaderID)
	clusterID := rn.Status().ClusterID

	postAppend := func(args raft.AppendArgs) *httptest.ResponseRecorder {
		payload, err := json.Marshal(args)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, "/raft/append-entries", bytes.NewReader(payload))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	// Only actual bbolt size overflow is rejected at the HTTP layer with 400 before Raft.
	for _, tc := range []struct {
		name  string
		entry raft.Entry
	}{
		{"set key exceeds bolt.MaxKeySize", raft.Entry{Idx: 1, Term: 1, Op: raft.OpSet, Key: strings.Repeat("k", bolt.MaxKeySize+1), Val: "v"}},
		{"del key exceeds bolt.MaxKeySize", raft.Entry{Idx: 1, Term: 1, Op: raft.OpDel, Key: strings.Repeat("k", bolt.MaxKeySize+1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := postAppend(raft.AppendArgs{
				ClusterID: clusterID,
				Term:      1,
				LeaderID:  leaderID,
				Entries:   []raft.Entry{tc.entry},
			})
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
			}
			st := rn.Status()
			if st.LastIndex != 0 || st.Term != 0 {
				t.Fatalf("rejected entry mutated Raft state: LastIndex=%d Term=%d", st.LastIndex, st.Term)
			}
		})
	}

	// Structural/semantic errors are NOT filtered by client policy; Raft handles them
	// (recording the leader's term and returning an error -> 503 with LastIndex unchanged).
	for _, tc := range []struct {
		name  string
		term  uint64
		entry raft.Entry
	}{
		{"empty key set", 1, raft.Entry{Idx: 1, Term: 1, Op: raft.OpSet, Key: "", Val: "v"}},
		{"del with value", 2, raft.Entry{Idx: 1, Term: 2, Op: raft.OpDel, Key: "k", Val: "nonempty"}},
		{"unknown op", 3, raft.Entry{Idx: 1, Term: 3, Op: raft.OpType("bad"), Key: "k"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := postAppend(raft.AppendArgs{
				ClusterID: clusterID,
				Term:      tc.term,
				LeaderID:  leaderID,
				Entries:   []raft.Entry{tc.entry},
			})
			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want 503 (Raft error); body=%s", rec.Code, rec.Body.String())
			}
			st := rn.Status()
			if st.Term != tc.term {
				t.Fatalf("expected Raft to record term %d, got %d", tc.term, st.Term)
			}
			if st.LastIndex != 0 {
				t.Fatalf("invalid entry should not append to Raft log: LastIndex=%d", st.LastIndex)
			}
		})
	}

	// Storeable entries that violate client policy (whitespace, >MaxKeyLength, newline, NUL)
	// and OpNoop are accepted by Raft per existing RPC semantics.
	storeable := []raft.Entry{
		{Idx: 1, Term: 3, Op: raft.OpNoop},
		{Idx: 2, Term: 3, Op: raft.OpSet, Key: "   ", Val: "ws"},
		{Idx: 3, Term: 3, Op: raft.OpSet, Key: strings.Repeat("k", MaxKeyLength+1), Val: "large"},
		{Idx: 4, Term: 3, Op: raft.OpSet, Key: "a\nb", Val: "nl"},
		{Idx: 5, Term: 3, Op: raft.OpSet, Key: "a\x00b", Val: "nul"},
	}
	rec := postAppend(raft.AppendArgs{
		ClusterID: clusterID,
		Term:      3,
		LeaderID:  leaderID,
		Entries:   storeable,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("storeable entries status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var reply raft.AppendReply
	if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
		t.Fatalf("unmarshal AppendReply: %v", err)
	}
	if !reply.Success || reply.Term != 3 {
		t.Fatalf("unexpected AppendReply: %+v", reply)
	}
	if got := rn.Status().LastIndex; got != uint64(len(storeable)) {
		t.Fatalf("LastIndex = %d, want %d", got, len(storeable))
	}
}

func TestSingleLeaderClientLimitsAndEmptyValue(t *testing.T) {
	router, _, rn := newTestRouter(t)
	rn.Start()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if rn.Status().Role == raft.Leader {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if rn.Status().Role != raft.Leader {
		t.Fatalf("single node did not become leader, status=%+v", rn.Status())
	}

	postJSON := func(path string, v any) *httptest.ResponseRecorder {
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}

	idxBefore := rn.Status().LastIndex

	// Over-limit SET key and value, and over-limit DEL key must return 400 before hitting the Raft log.
	if rec := postJSON("/set", map[string]string{"key": strings.Repeat("k", MaxKeyLength+1), "val": "v"}); rec.Code != http.StatusBadRequest {
		t.Fatalf("over-limit SET key status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	if rec := postJSON("/set", map[string]string{"key": "ok", "val": strings.Repeat("v", MaxValLength+1)}); rec.Code != http.StatusBadRequest {
		t.Fatalf("over-limit SET val status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	if rec := postJSON("/del", map[string]string{"key": strings.Repeat("k", MaxKeyLength+1)}); rec.Code != http.StatusBadRequest {
		t.Fatalf("over-limit DEL key status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	if got := rn.Status().LastIndex; got != idxBefore {
		t.Fatalf("rejected client request advanced LastIndex: %d -> %d", idxBefore, got)
	}

	// Max-limit SET, empty value SET, and max-limit DEL succeed.
	maxKey := strings.Repeat("k", MaxKeyLength)
	maxVal := strings.Repeat("v", MaxValLength)
	if rec := postJSON("/set", map[string]string{"key": maxKey, "val": maxVal}); rec.Code != http.StatusOK {
		t.Fatalf("max-limit SET status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if rec := postJSON("/set", map[string]string{"key": "empty", "val": ""}); rec.Code != http.StatusOK {
		t.Fatalf("empty-value SET status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	getRec := httptest.NewRecorder()
	router.ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, "/get?key=empty", nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET empty status = %d, want 200; body=%s", getRec.Code, getRec.Body.String())
	}
	var gotEmpty map[string]string
	if err := json.Unmarshal(getRec.Body.Bytes(), &gotEmpty); err != nil {
		t.Fatalf("unmarshal GET empty: %v", err)
	}
	if gotEmpty["val"] != "" {
		t.Fatalf("GET empty val = %q, want empty string", gotEmpty["val"])
	}

	getMaxRec := httptest.NewRecorder()
	router.ServeHTTP(getMaxRec, httptest.NewRequest(http.MethodGet, "/get?key="+maxKey, nil))
	if getMaxRec.Code != http.StatusOK {
		t.Fatalf("GET max key status = %d, want 200; body=%s", getMaxRec.Code, getMaxRec.Body.String())
	}

	if rec := postJSON("/del", map[string]string{"key": maxKey}); rec.Code != http.StatusOK {
		t.Fatalf("max-limit DEL status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	getDeletedRec := httptest.NewRecorder()
	router.ServeHTTP(getDeletedRec, httptest.NewRequest(http.MethodGet, "/get?key="+maxKey, nil))
	if getDeletedRec.Code != http.StatusNotFound {
		t.Fatalf("GET deleted max key status = %d, want 404; body=%s", getDeletedRec.Code, getDeletedRec.Body.String())
	}
}

func TestCORSMiddlewareAndPreflight(t *testing.T) {
	router, _, _ := newTestRouter(t)

	// Allowed dashboard preflight returns 204.
	req := httptest.NewRequest(http.MethodOptions, "/set", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "http://localhost:8002")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight status = %d, want 204; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:8002" {
		t.Fatalf("Access-Control-Allow-Origin = %q, want http://localhost:8002", got)
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}

	// Disallowed origin returns 403.
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed origin status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}

	// Same origin passes through.
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "http://localhost:8001")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("same origin status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	// Static assets enforce the same CORS rules.
	req = httptest.NewRequest(http.MethodGet, "/static/app.js", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "http://localhost:8002")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("allowed origin /static/app.js status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "http://localhost:8002" {
		t.Fatalf("/static/app.js Access-Control-Allow-Origin = %q, want http://localhost:8002", got)
	}

	req = httptest.NewRequest(http.MethodGet, "/static/app.js", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "https://evil.example")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("disallowed origin /static/app.js status = %d, want 403", rec.Code)
	}

	req = httptest.NewRequest(http.MethodOptions, "/static/app.js", nil)
	req.Host = "localhost:8001"
	req.Header.Set("Origin", "http://localhost:8002")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("preflight /static/app.js status = %d, want 204", rec.Code)
	}
}

func TestRequestIDAndBoundedRouteLabels(t *testing.T) {
	router, _, _ := newTestRouter(t)

	unknownPath := "/does-not-exist/secret-token-123"
	req := httptest.NewRequest(http.MethodGet, unknownPath, nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("unmatched status = %d, want 404", rec.Code)
	}
	if rec.Header().Get("X-Request-Id") == "" {
		t.Fatalf("expected X-Request-Id header on response")
	}

	GlobalMetrics.mu.RLock()
	_, leaked := GlobalMetrics.endpointHits[unknownPath]
	unmatchedCount := GlobalMetrics.endpointHits["unmatched"]
	GlobalMetrics.mu.RUnlock()
	if leaked {
		t.Fatalf("user-supplied unmatched path leaked into metrics: %s", unknownPath)
	}
	if unmatchedCount == 0 {
		t.Fatalf("expected unmatched endpoint hit to be recorded")
	}
}

func TestMetricsReportsAppliedIndexAndClose503(t *testing.T) {
	router, kv, _ := newTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal /metrics: %v", err)
	}
	kvMap, ok := payload["kv"].(map[string]any)
	if !ok {
		t.Fatalf("missing kv section in /metrics: %+v", payload)
	}
	if _, hasApplied := kvMap["applied_index"]; !hasApplied {
		t.Fatalf("missing kv.applied_index in /metrics: %+v", kvMap)
	}
	if _, hasOld := kvMap["next_wal_idx"]; hasOld {
		t.Fatalf("legacy kv.next_wal_idx should not be present in /metrics: %+v", kvMap)
	}

	if err := kv.Close(); err != nil {
		t.Fatalf("kv.Close: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("/metrics after close status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
}

func TestStaticAndIndexRoutes(t *testing.T) {
	router, _, _ := newTestRouter(t)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/ status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("/ Content-Type = %q, want text/html", ct)
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		req = httptest.NewRequest(method, "/static/app.js", nil)
		rec = httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s /static/app.js status = %d, want 200", method, rec.Code)
		}
	}
}
