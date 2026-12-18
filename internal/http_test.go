//go:build legacy

package internal

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mnah/nexus/internal/raft"
)

func setupTestServer(t *testing.T) (*KV, http.Handler) {
	t.Helper()
	c := newCluster(t, 1)
	m := c.members[0]
	m.node.Run()
	c.leader()
	return m.kv, *m.handler.Load()
}

func TestHTTPConsistentJSONResponses(t *testing.T) {
	_, router := setupTestServer(t)

	// 1. POST /set -> returns JSON with Content-Type: application/json
	setBody := `{"key":"greet","val":"hello"}`
	req := httptest.NewRequest(http.MethodPost, "/set", bytes.NewBufferString(setBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on set, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %s", ct)
	}

	var setResp struct {
		OK  bool   `json:"ok"`
		Idx uint64 `json:"idx"`
		Key string `json:"key"`
		Val string `json:"val"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&setResp); err != nil {
		t.Fatalf("failed to decode JSON response: %v", err)
	}
	if !setResp.OK || setResp.Idx != 2 || setResp.Key != "greet" || setResp.Val != "hello" {
		t.Fatalf("unexpected set response: %+v", setResp)
	}

	// 2. GET /get?key=greet -> returns JSON with Content-Type: application/json
	req = httptest.NewRequest(http.MethodGet, "/get?key=greet", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on get, got %d: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %s", ct)
	}

	var getResp struct {
		Key string `json:"key"`
		Val string `json:"val"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&getResp); err != nil {
		t.Fatalf("failed to decode get JSON: %v", err)
	}
	if getResp.Key != "greet" || getResp.Val != "hello" {
		t.Fatalf("unexpected get response: %+v", getResp)
	}

	// 3. GET /list -> returns JSON with Content-Type: application/json
	req = httptest.NewRequest(http.MethodGet, "/list", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on list, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %s", ct)
	}
	var listResp map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&listResp); err != nil {
		t.Fatalf("failed to decode list JSON: %v", err)
	}
	if listResp["greet"] != "hello" {
		t.Fatalf("unexpected list response: %+v", listResp)
	}

	// 5. POST /snapshot -> returns JSON with Content-Type: application/json
	req = httptest.NewRequest(http.MethodPost, "/snapshot", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on snapshot, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %s", ct)
	}

	// 6. POST /del -> returns JSON with Content-Type: application/json
	delBody := `{"key":"greet"}`
	req = httptest.NewRequest(http.MethodPost, "/del", bytes.NewBufferString(delBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on del, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type, got %s", ct)
	}

	var delResp struct {
		OK  bool   `json:"ok"`
		Idx uint64 `json:"idx"`
		Key string `json:"key"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&delResp); err != nil {
		t.Fatalf("failed to decode del JSON: %v", err)
	}
	if !delResp.OK || delResp.Idx != 3 || delResp.Key != "greet" {
		t.Fatalf("unexpected del response: %+v", delResp)
	}

	// 7. GET /get?key=greet (now deleted) -> 404 with JSON error
	req = httptest.NewRequest(http.MethodGet, "/get?key=greet", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 Not Found, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json Content-Type on 404, got %s", ct)
	}
}

func TestHTTPInputValidation(t *testing.T) {
	_, router := setupTestServer(t)

	tests := []struct {
		name       string
		method     string
		url        string
		body       string
		wantCode   int
		wantErrSub string
	}{
		{
			name:       "empty key on /get",
			method:     http.MethodGet,
			url:        "/get?key=",
			body:       "",
			wantCode:   http.StatusBadRequest,
			wantErrSub: "key cannot be empty",
		},
		{
			name:       "whitespace key on /get",
			method:     http.MethodGet,
			url:        "/get?key=%20%20%20",
			body:       "",
			wantCode:   http.StatusBadRequest,
			wantErrSub: "key cannot be empty",
		},
		{
			name:       "oversized key on /get",
			method:     http.MethodGet,
			url:        "/get?key=" + strings.Repeat("a", 1025),
			body:       "",
			wantCode:   http.StatusBadRequest,
			wantErrSub: "key exceeds maximum length",
		},
		{
			name:       "key with newline on /set",
			method:     http.MethodPost,
			url:        "/set",
			body:       `{"key":"foo\nbar","val":"123"}`,
			wantCode:   http.StatusBadRequest,
			wantErrSub: "key contains invalid characters",
		},
		{
			name:       "empty key on /set",
			method:     http.MethodPost,
			url:        "/set",
			body:       `{"key":"","val":"123"}`,
			wantCode:   http.StatusBadRequest,
			wantErrSub: "key cannot be empty",
		},
		{
			name:       "missing val on /set",
			method:     http.MethodPost,
			url:        "/set",
			body:       `{"key":"foo"}`,
			wantCode:   http.StatusBadRequest,
			wantErrSub: "missing required field: val",
		},
		{
			name:       "oversized val on /set",
			method:     http.MethodPost,
			url:        "/set",
			body:       fmt.Sprintf(`{"key":"foo","val":"%s"}`, strings.Repeat("x", 1024*1024+1)),
			wantCode:   http.StatusBadRequest,
			wantErrSub: "val exceeds maximum length",
		},
		{
			name:       "negative interval on /config/snapshot",
			method:     http.MethodPost,
			url:        "/config/snapshot",
			body:       `{"interval_secs": -10}`,
			wantCode:   http.StatusBadRequest,
			wantErrSub: "interval_secs must be >= 0",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.url, bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("expected status %d, got %d, body: %s", tc.wantCode, rec.Code, rec.Body.String())
			}

			var errResp struct {
				Error string `json:"error"`
			}
			if err := json.NewDecoder(rec.Body).Decode(&errResp); err != nil {
				t.Fatalf("expected json error response: %v", err)
			}
			if !strings.Contains(errResp.Error, tc.wantErrSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErrSub, errResp.Error)
			}
		})
	}
}

func TestHTTPObservabilityEndpoints(t *testing.T) {
	kv, router := setupTestServer(t)

	// 1. /healthz
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /healthz, got %d", rec.Code)
	}

	// 2. /readyz
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /readyz, got %d", rec.Code)
	}

	// 3. /metrics (JSON)
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Fatalf("expected application/json for metrics, got %s", ct)
	}

	var metricsResp map[string]any
	if err := json.NewDecoder(rec.Body).Decode(&metricsResp); err != nil {
		t.Fatalf("expected valid JSON from /metrics: %v", err)
	}
	if _, ok := metricsResp["uptime_seconds"]; !ok {
		t.Fatalf("metrics missing uptime_seconds: %v", metricsResp)
	}

	// Test /readyz returns 503 when KV is closed
	_ = kv.Close()
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 on /readyz after KV is closed, got %d", rec.Code)
	}
}

func TestRaftHTTPFollowerRejectionAndLeaderAcceptance(t *testing.T) {
	tmpDir := t.TempDir()
	walPath := filepath.Join(tmpDir, "raft_http.wal")
	kv, err := NewKV(walPath)
	if err != nil {
		t.Fatalf("NewKV failed: %v", err)
	}
	defer kv.Close()

	// Create a practice Raft node as a follower with a known leader.
	node, err := raft.OpenNode(t.Context(), "node-2:8002", []string{"node-1:8001", "node-3:8003"}, kv, raft.NewHTTPTransport(time.Second), walPath+".raft")
	if err != nil {
		t.Fatal(err)
	}
	node.Run()
	router := NewRouter(kv, node)
	rec0 := httptest.NewRecorder()
	router.ServeHTTP(rec0, httptest.NewRequest("POST", "/del", strings.NewReader(`{"key":"x"}`)))
	if rec0.Code != 503 {
		t.Fatal(rec0.Code)
	}
	defer node.Close()

	if _, err := node.AppendEntries(context.Background(), raft.AppendArgs{
		Term:     1,
		LeaderID: "node-1:8001", ClusterID: node.Status().ClusterID,
	}); err != nil {
		t.Fatalf("failed to establish follower state: %v", err)
	}

	// 1. /raft/status
	req := httptest.NewRequest(http.MethodGet, "/raft/status", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /raft/status, got %d", rec.Code)
	}

	// 2. Follower rejects POST /set and returns leader address!
	setBody := `{"key":"k1","val":"v1"}`
	req = httptest.NewRequest(http.MethodPost, "/set", bytes.NewBufferString(setBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 Forbidden on follower write, got %d", rec.Code)
	}
	var errResp map[string]any
	if err := json.NewDecoder(rec.Body).Decode(&errResp); err != nil {
		t.Fatalf("failed to decode follower rejection: %v", err)
	}
	if errResp["error"] != "not leader" || errResp["leader"] != "node-1:8001" {
		t.Fatalf("unexpected rejection payload: %+v", errResp)
	}

	_, router = setupTestServer(t)
	req = httptest.NewRequest(http.MethodPost, "/set", bytes.NewBufferString(setBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on leader write, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestHTTPWebUIServing(t *testing.T) {
	_, router := setupTestServer(t)

	// 1. GET / should return index.html
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on /, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/html") {
		t.Fatalf("expected text/html content-type on /, got %s", ct)
	}
	if !strings.Contains(rec.Body.String(), "Nexus") {
		t.Fatalf("expected index.html content on /")
	}

	// 2. GET /static/app.css should return CSS
	req = httptest.NewRequest(http.MethodGet, "/static/app.css", nil)
	rec = httptest.NewRecorder()
	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on /static/app.css, got %d", rec.Code)
	}
}

func TestDashboardOriginsAndMetricsPrivacy(t *testing.T) {
	_, router := setupTestServer(t)
	for _, tc := range []struct {
		origin string
		want   int
	}{
		{"https://example.org", 403}, {"null", 403}, {"http://localhost:8002", 200}, {"", 200},
	} {
		req := httptest.NewRequest("GET", "http://localhost:8001/list", nil)
		req.Header.Set("Origin", tc.origin)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != tc.want || rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%q: %d %v", tc.origin, rec.Code, rec.Header())
		}
		if tc.want == 403 && rec.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatal("unexpected CORS access")
		}
	}
	for _, path := range []string{"/private-path-123", "/static/private-path-123"} {
		router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", path, nil))
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if strings.Contains(rec.Body.String(), "private-path-123") {
		t.Fatal("retained raw request path")
	}
}
