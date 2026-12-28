package internal

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
	"mnah/nexus/web"
)

const (
	// MaxKeyLength is the maximum allowed length for a key (1 KB).
	MaxKeyLength = 1024
	// MaxValLength is the maximum allowed length for a value (1 MB).
	MaxValLength = 1024 * 1024
	// MaxBodyBytes limits HTTP request bodies to 8 MB to prevent memory exhaustion.
	MaxBodyBytes = 8 * 1024 * 1024
	// maxSmallBodyBytes limits small control/vote JSON bodies to 64 KB.
	maxSmallBodyBytes = 64 * 1024
	// statusClientClosedRequest records when a client cancels before a response is written.
	statusClientClosedRequest = 499
)

// HasLoneSurrogate reports whether raw JSON bytes contain an unpaired UTF-16
// surrogate escape (\uD800-\uDFFF) inside a string literal.
func HasLoneSurrogate(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		if !inString {
			if raw[i] == '"' {
				inString = true
			}
			continue
		}
		if raw[i] == '"' {
			inString = false
			continue
		}
		if raw[i] != '\\' {
			continue
		}
		if i+1 >= len(raw) {
			return false
		}
		if raw[i+1] != 'u' {
			i++
			continue
		}
		if i+6 > len(raw) {
			return false
		}
		u1, err := strconv.ParseUint(string(raw[i+2:i+6]), 16, 16)
		if err != nil {
			i += 5
			continue
		}
		if u1 >= 0xDC00 && u1 <= 0xDFFF {
			return true
		}
		if u1 >= 0xD800 && u1 <= 0xDBFF {
			if i+12 > len(raw) || raw[i+6] != '\\' || raw[i+7] != 'u' {
				return true
			}
			u2, err := strconv.ParseUint(string(raw[i+8:i+12]), 16, 16)
			if err != nil || u2 < 0xDC00 || u2 > 0xDFFF {
				return true
			}
			i += 11
			continue
		}
		i += 5
	}
	return false
}

func decodeStrictJSON(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8")
	}
	if HasLoneSurrogate(raw) {
		return errors.New("lone UTF-16 surrogate escape")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return errors.New("trailing data")
	}
	return nil
}

// writeJSON writes a JSON response with the appropriate Content-Type header.
func writeJSON(w http.ResponseWriter, statusCode int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(data)
}

// writeError writes a structured JSON error response.
func writeError(w http.ResponseWriter, statusCode int, message string) {
	writeJSON(w, statusCode, map[string]string{"error": message})
}

// validateKey checks for non-empty key, length limit, and illegal characters.
func validateKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("key cannot be empty")
	}
	if len(key) > MaxKeyLength {
		return fmt.Errorf("key exceeds maximum length of %d bytes", MaxKeyLength)
	}
	if strings.ContainsAny(key, "\r\n\x00") {
		return fmt.Errorf("key contains invalid characters")
	}
	return nil
}

// validateVal allows an explicit empty string and checks the byte limit.
func validateVal(val string) error {
	if len(val) > MaxValLength {
		return fmt.Errorf("val exceeds maximum length of %d bytes", MaxValLength)
	}
	return nil
}

// validateRaftEntry rejects only entries that exceed bbolt's key/value size limits.
// All structural and semantic validation is left to Raft.
func validateRaftEntry(e raft.Entry) error {
	if len(e.Key) > bolt.MaxKeySize {
		return fmt.Errorf("key exceeds bbolt maximum size of %d bytes", bolt.MaxKeySize)
	}
	if len(e.Val) > bolt.MaxValueSize {
		return fmt.Errorf("val exceeds bbolt maximum size of %d bytes", bolt.MaxValueSize)
	}
	return nil
}

func dashboardOrigin(origin string) bool {
	switch origin {
	case "http://localhost:8001", "http://localhost:8002", "http://localhost:8003", "http://localhost:8080",
		"http://127.0.0.1:8001", "http://127.0.0.1:8002", "http://127.0.0.1:8003", "http://127.0.0.1:8080":
		return true
	}
	return false
}

// CORSMiddleware allows cross-origin requests so the web dashboard can communicate across cluster ports.
func CORSMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" {
			scheme := "http://"
			if r.TLS != nil {
				scheme = "https://"
			}
			if origin != scheme+r.Host && !(dashboardOrigin(origin) && dashboardOrigin(scheme+r.Host)) {
				writeError(w, http.StatusForbidden, "origin not allowed")
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
		}
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeNotLeader(w http.ResponseWriter, leaderID string) {
	writeJSON(w, http.StatusForbidden, map[string]string{
		"error":  "not leader",
		"leader": leaderID,
	})
}

func writeRaftError(w http.ResponseWriter, raftNode *raft.Node, err error) {
	st := raftNode.Status()
	if (err == nil || errors.Is(err, raft.ErrNotLeader)) && st.Role == raft.Follower && st.LeaderID != "" {
		writeNotLeader(w, st.LeaderID)
		return
	}
	writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
}

func echoRouteLabel(c echo.Context) string {
	if path := c.Path(); path != "" {
		return path
	}
	return "unmatched"
}

func echoObserveMiddleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			start := time.Now()
			err := next(c)
			if err != nil {
				c.Error(err)
			}
			status := c.Response().Status
			if status == 0 {
				status = http.StatusOK
			}
			route := echoRouteLabel(c)
			GlobalMetrics.RecordRequest(route, status)

			req := c.Request()
			// Don't spam logs for high-frequency polling on healthz/metrics/raft
			if req.URL.Path != "/healthz" && req.URL.Path != "/readyz" && req.URL.Path != "/metrics" && !strings.HasPrefix(req.URL.Path, "/raft/") {
				slog.Info("http request",
					"method", req.Method,
					"path", route,
					"status", status,
					"duration_ms", time.Since(start).Milliseconds(),
					"remote", req.RemoteAddr,
				)
			}
			return nil
		}
	}
}

// NewRouter wires the HTTP API backed by the KV service and recovered Raft node.
func NewRouter(kv *KV, raftNode *raft.Node) http.Handler {
	if kv == nil || raftNode == nil || !raftNode.Ready() {
		panic("NewRouter needs a recovered Raft node and KV")
	}
	e := echo.New()
	e.HideBanner = true
	e.HidePort = true

	// Run CORS before routing so OPTIONS preflights return 204 and disallowed origins return 403.
	e.Pre(echo.WrapMiddleware(CORSMiddleware))
	e.Use(middleware.RequestID())
	e.Use(echoObserveMiddleware())
	e.Use(middleware.Recover())

	fileServer := echo.WrapHandler(http.StripPrefix("/static/", http.FileServer(http.FS(web.Files))))
	e.Match([]string{http.MethodGet, http.MethodHead}, "/static/*", fileServer)
	e.GET("/", echo.WrapHandler(http.HandlerFunc(handleIndex)))
	e.GET("/healthz", echo.WrapHandler(handleHealthz(kv, raftNode)))
	e.GET("/readyz", echo.WrapHandler(handleReadyz(kv, raftNode)))
	e.GET("/metrics", echo.WrapHandler(handleMetrics(kv)))

	e.GET("/raft/status", echo.WrapHandler(handleRaftStatus(raftNode)))
	e.POST("/raft/request-vote", echo.WrapHandler(handleRequestVote(raftNode)))
	e.POST("/raft/append-entries", echo.WrapHandler(handleAppendEntries(raftNode)))

	e.GET("/get", echo.WrapHandler(handleGet(kv, raftNode)))
	e.GET("/list", echo.WrapHandler(handleList(kv, raftNode)))
	e.POST("/snapshot", echo.WrapHandler(handleSnapshot(kv, raftNode)))
	e.POST("/config/snapshot", echo.WrapHandler(handleConfigSnapshot(kv, raftNode)))
	e.POST("/set", echo.WrapHandler(handleMutation(raftNode, raft.OpSet)))
	e.POST("/del", echo.WrapHandler(handleMutation(raftNode, raft.OpDel)))
	return e
}

func handleIndex(w http.ResponseWriter, r *http.Request) {
	indexData, err := web.Files.ReadFile("index.html")
	if err != nil {
		http.Error(w, "index.html not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(indexData)
}

func handleHealthz(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !raftNode.Ready() || kv.Closed() {
			writeError(w, http.StatusServiceUnavailable, "node unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "healthy"})
	}
}

func handleReadyz(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !raftNode.Ready() {
			writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			return
		}
		if kv.Closed() {
			writeError(w, http.StatusServiceUnavailable, "service is shutting down")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"status":   "ready",
			"writable": raftNode.Status().Writable,
		})
	}
}

func handleMetrics(kv *KV) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		summary, err := GlobalMetrics.summaryWithStats(kv)
		if err != nil {
			if errors.Is(err, ErrClosed) {
				writeError(w, http.StatusServiceUnavailable, "node unavailable")
				return
			}
			slog.Error("storage stats failed", "error", err)
			writeError(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		writeJSON(w, http.StatusOK, summary)
	}
}

func handleRaftStatus(raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		st := raftNode.Status()
		writeJSON(w, http.StatusOK, map[string]any{
			"id":            st.ID,
			"role":          st.Role.String(),
			"term":          st.Term,
			"leader":        st.LeaderID,
			"peers":         st.Peers,
			"cluster_id":    st.ClusterID,
			"writable":      st.Writable,
			"last_index":    st.LastIndex,
			"commit_index":  st.CommitIndex,
			"applied_index": st.AppliedIndex,
			"applied_term":  st.AppliedTerm,
		})
	}
}

func handleRequestVote(raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var args raft.VoteArgs
		if err := decodeStrictJSON(w, r, maxSmallBodyBytes, &args); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		reply, err := raftNode.RequestVote(args)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			return
		}
		writeJSON(w, http.StatusOK, reply)
	}
}

func handleAppendEntries(raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var args raft.AppendArgs
		if err := decodeStrictJSON(w, r, raft.MaxAppendBytes, &args); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		for _, entry := range args.Entries {
			if err := validateRaftEntry(entry); err != nil {
				writeError(w, http.StatusBadRequest, "invalid entry: "+err.Error())
				return
			}
		}
		reply, err := raftNode.AppendEntries(args)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			return
		}
		writeJSON(w, http.StatusOK, reply)
	}
}

// handleGet serves reads from the local store on both leader and read replicas.
func handleGet(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !raftNode.Ready() || kv.Closed() {
			writeError(w, http.StatusServiceUnavailable, "node unavailable")
			return
		}
		key := r.URL.Query().Get("key")
		if err := validateKey(key); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		val, ok, err := kv.get(key)
		if err != nil {
			if errors.Is(err, ErrClosed) {
				writeError(w, http.StatusServiceUnavailable, "node unavailable")
				return
			}
			slog.Error("storage read failed", "op", "get", "error", err)
			writeError(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		GlobalMetrics.IncGet()
		if !ok {
			writeError(w, http.StatusNotFound, "key not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{
			"key": key,
			"val": val,
		})
	}
}

func handleList(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !raftNode.Ready() || kv.Closed() {
			writeError(w, http.StatusServiceUnavailable, "node unavailable")
			return
		}
		items, err := kv.list()
		if err != nil {
			if errors.Is(err, ErrClosed) {
				writeError(w, http.StatusServiceUnavailable, "node unavailable")
				return
			}
			slog.Error("storage read failed", "op", "list", "error", err)
			writeError(w, http.StatusServiceUnavailable, "storage unavailable")
			return
		}
		GlobalMetrics.IncList()
		writeJSON(w, http.StatusOK, items)
	}
}

func handleSnapshot(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if st := raftNode.Status(); st.Role != raft.Leader {
			writeRaftError(w, raftNode, raft.ErrNotLeader)
			return
		}
		if err := kv.Snapshot(); err != nil {
			if errors.Is(err, ErrClosed) {
				writeError(w, http.StatusServiceUnavailable, "service is shutting down")
				return
			}
			slog.Error("storage operation failed", "error", err)
			writeError(w, http.StatusInternalServerError, "storage operation failed")
			return
		}
		GlobalMetrics.IncSnapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "snapshot complete",
		})
	}
}

func handleConfigSnapshot(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if st := raftNode.Status(); st.Role != raft.Leader {
			writeRaftError(w, raftNode, raft.ErrNotLeader)
			return
		}
		var req struct {
			IntervalSecs *int `json:"interval_secs"`
		}
		if err := decodeStrictJSON(w, r, maxSmallBodyBytes, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		if req.IntervalSecs == nil {
			writeError(w, http.StatusBadRequest, "missing required field: interval_secs")
			return
		}
		if *req.IntervalSecs < 0 {
			writeError(w, http.StatusBadRequest, "interval_secs must be >= 0")
			return
		}
		if *req.IntervalSecs > int(math.MaxInt64/int64(time.Second)) {
			writeError(w, http.StatusBadRequest, "interval_secs is too large")
			return
		}
		if err := kv.SetTiming(time.Duration(*req.IntervalSecs) * time.Second); err != nil {
			if errors.Is(err, ErrClosed) {
				writeError(w, http.StatusServiceUnavailable, "service is shutting down")
				return
			}
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":            true,
			"interval_secs": *req.IntervalSecs,
		})
	}
}

func handleMutation(raftNode *raft.Node, op raft.OpType) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key string  `json:"key"`
			Val *string `json:"val"`
		}
		if err := decodeStrictJSON(w, r, MaxBodyBytes, &req); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		if err := validateKey(req.Key); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		e := raft.Entry{Op: op, Key: req.Key}
		if op == raft.OpSet {
			if req.Val == nil {
				writeError(w, http.StatusBadRequest, "missing required field: val")
				return
			}
			if err := validateVal(*req.Val); err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			e.Val = *req.Val
		}
		idx, err := raftNode.Submit(r.Context(), e)
		if r.Context().Err() != nil {
			w.WriteHeader(statusClientClosedRequest)
			return
		}
		if err != nil {
			writeRaftError(w, raftNode, err)
			return
		}
		if op == raft.OpSet {
			GlobalMetrics.IncSet()
		} else {
			GlobalMetrics.IncDel()
		}
		resp := map[string]any{"ok": true, "idx": idx, "key": e.Key}
		if op == raft.OpSet {
			resp["val"] = e.Val
		}
		writeJSON(w, http.StatusOK, resp)
	}
}
