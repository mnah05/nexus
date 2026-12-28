package internal

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	bolt "go.etcd.io/bbolt"

	"mnah/nexus/internal/raft"
)

func (s *apiServer) writeRaftError(c echo.Context, err error) error {
	st := s.raft.Status()
	if (err == nil || errors.Is(err, raft.ErrNotLeader)) && st.Role == raft.Follower && st.LeaderID != "" {
		return c.JSON(http.StatusForbidden, errorResponse{Error: "not leader", Leader: st.LeaderID})
	}
	return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "Raft unavailable"})
}

func writeStorageError(c echo.Context, op string, err error) error {
	if errors.Is(err, ErrClosed) {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	slog.Error("storage read failed", "op", op, "error", err)
	return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "storage unavailable"})
}

func validateKey(key string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("key cannot be empty")
	}
	if len(key) > MaxKeyLength {
		return fmt.Errorf("key exceeds maximum length of %d bytes", MaxKeyLength)
	}
	if strings.ContainsAny(key, "\r\n\x00") {
		return errors.New("key contains invalid characters")
	}
	return nil
}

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
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_ = json.NewEncoder(w).Encode(errorResponse{Error: "origin not allowed"})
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
