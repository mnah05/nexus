package internal

import (
	"errors"
	"log/slog"
	"math"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"

	"mnah/nexus/internal/consensus"
)

type errorResponse struct {
	Error  string `json:"error"`
	Leader string `json:"leader,omitempty"`
}

type healthResponse struct {
	Status string `json:"status"`
}

type readyResponse struct {
	Status   string `json:"status"`
	Writable bool   `json:"writable"`
}

type kvResponse struct {
	Key string `json:"key"`
	Val string `json:"val"`
}

type mutationRequest struct {
	Key string  `json:"key"`
	Val *string `json:"val"`
}

type mutationResponse struct {
	OK  bool    `json:"ok"`
	Idx uint64  `json:"idx"`
	Key string  `json:"key"`
	Val *string `json:"val,omitempty"`
}

type snapshotResponse struct {
	OK      bool   `json:"ok"`
	Message string `json:"message"`
}

type snapshotConfigRequest struct {
	IntervalSecs *int `json:"interval_secs"`
}

type snapshotConfigResponse struct {
	OK           bool `json:"ok"`
	IntervalSecs int  `json:"interval_secs"`
}

// --- Health & observability ---

func (s *apiServer) handleHealthz(c echo.Context) error {
	if !s.raft.Ready() || s.kv.Closed() || s.kv.Failure() != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	return c.JSON(http.StatusOK, healthResponse{Status: "healthy"})
}

func (s *apiServer) handleReadyz(c echo.Context) error {
	if !s.raft.Ready() || s.kv.Failure() != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "Raft unavailable"})
	}
	if s.kv.Closed() {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "service is shutting down"})
	}
	return c.JSON(http.StatusOK, readyResponse{
		Status:   "ready",
		Writable: s.raft.Status().Writable,
	})
}

func (s *apiServer) handleMetrics(c echo.Context) error {
	summary, err := s.metrics.summaryWithStats(s.kv, s.raft)
	if err != nil {
		return writeStorageError(c, "stats", err)
	}
	return c.JSON(http.StatusOK, summary)
}

// --- Raft status ---

func (s *apiServer) handleRaftStatus(c echo.Context) error {
	return c.JSON(http.StatusOK, s.raft.Status())
}

// --- Key-value API ---

// handleGet serves reads from the local store on both leader and followers.
func (s *apiServer) handleGet(c echo.Context) error {
	if !s.raft.Ready() || s.kv.Closed() || s.kv.Failure() != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	key := c.QueryParam("key")
	if err := validateKey(key); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
	}
	val, ok, err := s.kv.get(key)
	if err != nil {
		return writeStorageError(c, "get", err)
	}
	s.metrics.IncGet()
	if !ok {
		return c.JSON(http.StatusNotFound, errorResponse{Error: "key not found"})
	}
	return c.JSON(http.StatusOK, kvResponse{Key: key, Val: val})
}

func (s *apiServer) handleList(c echo.Context) error {
	if !s.raft.Ready() || s.kv.Closed() || s.kv.Failure() != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	items, err := s.kv.list()
	if err != nil {
		return writeStorageError(c, "list", err)
	}
	s.metrics.IncList()
	return c.JSON(http.StatusOK, items)
}

func (s *apiServer) handleMutation(op string) echo.HandlerFunc {
	return func(c echo.Context) error {
		var req mutationRequest
		if err := decodeStrictJSON(c.Response(), c.Request(), MaxBodyBytes, &req); err != nil {
			return c.JSON(http.StatusBadRequest, errorResponse{Error: "bad json: " + err.Error()})
		}
		if err := validateKey(req.Key); err != nil {
			return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
		}
		cmd := consensus.Command{Op: op, Key: req.Key}
		if op == consensus.OpSet {
			if req.Val == nil {
				return c.JSON(http.StatusBadRequest, errorResponse{Error: "missing required field: val"})
			}
			if err := validateVal(*req.Val); err != nil {
				return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
			}
			cmd.Value = *req.Val
		}

		idx, err := s.raft.Submit(c.Request().Context(), cmd)
		if c.Request().Context().Err() != nil {
			return c.NoContent(statusClientClosedRequest)
		}
		if err != nil {
			return s.writeRaftError(c, err)
		}

		resp := mutationResponse{OK: true, Idx: idx, Key: cmd.Key}
		if op == consensus.OpSet {
			s.metrics.IncSet()
			resp.Val = &cmd.Value
		} else {
			s.metrics.IncDel()
		}
		return c.JSON(http.StatusOK, resp)
	}
}

// --- Backup snapshot administration ---

func (s *apiServer) handleSnapshot(c echo.Context) error {
	if !s.raft.IsLeader() {
		return s.writeRaftError(c, consensus.ErrNotLeader)
	}
	if err := s.kv.Snapshot(); err != nil {
		if errors.Is(err, ErrClosed) {
			return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "service is shutting down"})
		}
		slog.Error("storage operation failed", "error", err)
		return c.JSON(http.StatusInternalServerError, errorResponse{Error: "storage operation failed"})
	}
	s.metrics.IncSnapshot()
	return c.JSON(http.StatusOK, snapshotResponse{OK: true, Message: "snapshot complete"})
}

func (s *apiServer) handleConfigSnapshot(c echo.Context) error {
	if !s.raft.IsLeader() {
		return s.writeRaftError(c, consensus.ErrNotLeader)
	}
	var req snapshotConfigRequest
	if err := decodeStrictJSON(c.Response(), c.Request(), maxSmallBodyBytes, &req); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "bad json: " + err.Error()})
	}
	if req.IntervalSecs == nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "missing required field: interval_secs"})
	}
	if *req.IntervalSecs < 0 {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "interval_secs must be >= 0"})
	}
	if *req.IntervalSecs > int(math.MaxInt64/int64(time.Second)) {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "interval_secs is too large"})
	}
	if err := s.kv.SetTiming(time.Duration(*req.IntervalSecs) * time.Second); err != nil {
		if errors.Is(err, ErrClosed) {
			return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "service is shutting down"})
		}
		return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
	}
	return c.JSON(http.StatusOK, snapshotConfigResponse{OK: true, IntervalSecs: *req.IntervalSecs})
}
