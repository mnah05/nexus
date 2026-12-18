package internal

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func newTestRouter(t *testing.T) (http.Handler, *KV, *raft.Node) {
	t.Helper()
	walPath := filepath.Join(t.TempDir(), "wal.log")
	kv, err := NewKV(walPath)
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
		StatePath: walPath + ".raft",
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
