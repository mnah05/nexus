package internal

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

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
)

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

// SlogLoggingMiddleware logs requests using slog with execution duration and status code.
func SlogLoggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusResponseWriter{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rw, r)
		duration := time.Since(start)

		// Don't spam logs for high-frequency polling on healthz/metrics/raft
		if r.URL.Path != "/healthz" && r.URL.Path != "/readyz" && r.URL.Path != "/metrics" && !strings.HasPrefix(r.URL.Path, "/raft/") {
			slog.Info("http request",
				"method", r.Method,
				"path", routeLabel(r),
				"status", rw.statusCode,
				"duration_ms", duration.Milliseconds(),
				"remote", r.RemoteAddr,
			)
		}
	})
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

// NewRouter wires the HTTP API backed by the KV service and recovered Raft node.
func NewRouter(kv *KV, raftNode *raft.Node) http.Handler {
	if kv == nil || raftNode == nil || !raftNode.Ready() {
		panic("NewRouter needs a recovered Raft node and KV")
	}
	r := chi.NewRouter()

	r.Use(CORSMiddleware)
	r.Use(middleware.RequestID)
	r.Use(middleware.Recoverer)
	r.Use(MetricsMiddleware)
	r.Use(SlogLoggingMiddleware)

	fileServer := http.FileServer(http.FS(web.Files))
	r.Handle("/static/*", http.StripPrefix("/static/", fileServer))
	r.Get("/", handleIndex)
	r.Get("/healthz", handleHealthz(kv, raftNode))
	r.Get("/readyz", handleReadyz(kv, raftNode))
	r.Get("/metrics", handleMetrics(kv))

	r.Get("/raft/status", handleRaftStatus(raftNode))
	r.Post("/raft/request-vote", handleRequestVote(raftNode))
	r.Post("/raft/append-entries", handleAppendEntries(raftNode))

	r.Get("/get", handleGet(kv))
	r.Get("/list", handleList(kv))
	r.Post("/snapshot", handleSnapshot(kv, raftNode))
	r.Post("/config/snapshot", handleConfigSnapshot(kv, raftNode))
	r.Post("/set", handleMutation(raftNode, raft.OpSet))
	r.Post("/del", handleMutation(raftNode, raft.OpDel))
	return r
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
		writeJSON(w, http.StatusOK, GlobalMetrics.Summary(kv))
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
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		var args raft.VoteArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		reply, err := raftNode.RequestVote(r.Context(), args)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			return
		}
		writeJSON(w, http.StatusOK, reply)
	}
}

func handleAppendEntries(raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, raft.MaxAppendBytes)
		var args raft.AppendArgs
		if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		reply, err := raftNode.AppendEntries(r.Context(), args)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			return
		}
		writeJSON(w, http.StatusOK, reply)
	}
}

// handleGet serves reads from the local store on both leader and read replicas.
func handleGet(kv *KV) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		GlobalMetrics.IncGet()
		key := r.URL.Query().Get("key")
		if err := validateKey(key); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		val, ok := kv.Get(key)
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

func handleList(kv *KV) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		GlobalMetrics.IncList()
		writeJSON(w, http.StatusOK, kv.List())
	}
}

func handleSnapshot(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if st := raftNode.Status(); st.Role != raft.Leader {
			writeNotLeader(w, st.LeaderID)
			return
		}
		GlobalMetrics.IncSnapshot()
		if err := kv.Snapshot(); err != nil {
			slog.Error("storage operation failed", "error", err)
			writeError(w, http.StatusInternalServerError, "storage operation failed")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "snapshot complete",
		})
	}
}

func handleConfigSnapshot(kv *KV, raftNode *raft.Node) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if st := raftNode.Status(); st.Role != raft.Leader {
			writeNotLeader(w, st.LeaderID)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		var req struct {
			IntervalSecs *int `json:"interval_secs"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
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
		if err := kv.SetTiming(time.Duration(*req.IntervalSecs) * time.Second); err != nil {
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
		r.Body = http.MaxBytesReader(w, r.Body, MaxBodyBytes)
		var req struct {
			Key string  `json:"key"`
			Val *string `json:"val"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, http.StatusBadRequest, "bad json: "+err.Error())
			return
		}
		if err := validateKey(req.Key); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		e := raft.Entry{Op: op, Key: req.Key}
		if op == raft.OpSet {
			GlobalMetrics.IncSet()
			if req.Val == nil {
				writeError(w, http.StatusBadRequest, "missing required field: val")
				return
			}
			if err := validateVal(*req.Val); err != nil {
				writeError(w, http.StatusBadRequest, err.Error())
				return
			}
			e.Val = *req.Val
		} else {
			GlobalMetrics.IncDel()
		}
		idx, err := raftNode.Submit(r.Context(), e)
		if r.Context().Err() != nil {
			return
		}
		if err != nil {
			st := raftNode.Status()
			if err == raft.ErrNotLeader && st.Role == raft.Follower && st.LeaderID != "" {
				writeNotLeader(w, st.LeaderID)
			} else {
				writeError(w, http.StatusServiceUnavailable, "Raft unavailable")
			}
			return
		}
		resp := map[string]any{"ok": true, "idx": idx, "key": e.Key}
		if op == raft.OpSet {
			resp["val"] = e.Val
		}
		writeJSON(w, http.StatusOK, resp)
	}
}
