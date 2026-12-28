package internal

import (
	"errors"
	"log/slog"
	"math"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"

	"mnah/nexus/internal/raft"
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

type raftStatusResponse struct {
	ID           string   `json:"id"`
	Role         string   `json:"role"`
	Term         uint64   `json:"term"`
	Leader       string   `json:"leader"`
	Peers        []string `json:"peers"`
	ClusterID    string   `json:"cluster_id"`
	Writable     bool     `json:"writable"`
	LastIndex    uint64   `json:"last_index"`
	CommitIndex  uint64   `json:"commit_index"`
	AppliedIndex uint64   `json:"applied_index"`
	AppliedTerm  uint64   `json:"applied_term"`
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
	if !s.raft.Ready() || s.kv.Closed() {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	return c.JSON(http.StatusOK, healthResponse{Status: "healthy"})
}

func (s *apiServer) handleReadyz(c echo.Context) error {
	if !s.raft.Ready() {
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
	summary, err := s.metrics.summaryWithStats(s.kv)
	if err != nil {
		return writeStorageError(c, "stats", err)
	}
	return c.JSON(http.StatusOK, summary)
}

// --- Raft RPC ---

func (s *apiServer) handleRaftStatus(c echo.Context) error {
	st := s.raft.Status()
	return c.JSON(http.StatusOK, raftStatusResponse{
		ID:           st.ID,
		Role:         st.Role.String(),
		Term:         st.Term,
		Leader:       st.LeaderID,
		Peers:        st.Peers,
		ClusterID:    st.ClusterID,
		Writable:     st.Writable,
		LastIndex:    st.LastIndex,
		CommitIndex:  st.CommitIndex,
		AppliedIndex: st.AppliedIndex,
		AppliedTerm:  st.AppliedTerm,
	})
}

func (s *apiServer) handleRequestVote(c echo.Context) error {
	var args raft.VoteArgs
	if err := decodeStrictJSON(c.Response(), c.Request(), maxSmallBodyBytes, &args); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "bad json: " + err.Error()})
	}
	reply, err := s.raft.RequestVote(args)
	if err != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "Raft unavailable"})
	}
	return c.JSON(http.StatusOK, reply)
}

func (s *apiServer) handleAppendEntries(c echo.Context) error {
	var args raft.AppendArgs
	if err := decodeStrictJSON(c.Response(), c.Request(), raft.MaxAppendBytes, &args); err != nil {
		return c.JSON(http.StatusBadRequest, errorResponse{Error: "bad json: " + err.Error()})
	}
	for _, entry := range args.Entries {
		if err := validateRaftEntry(entry); err != nil {
			return c.JSON(http.StatusBadRequest, errorResponse{Error: "invalid entry: " + err.Error()})
		}
	}
	reply, err := s.raft.AppendEntries(args)
	if err != nil {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "Raft unavailable"})
	}
	return c.JSON(http.StatusOK, reply)
}

// --- Key-value API ---

// handleGet serves reads from the local store on both leader and read replicas.
func (s *apiServer) handleGet(c echo.Context) error {
	if !s.raft.Ready() || s.kv.Closed() {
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
	if !s.raft.Ready() || s.kv.Closed() {
		return c.JSON(http.StatusServiceUnavailable, errorResponse{Error: "node unavailable"})
	}
	items, err := s.kv.list()
	if err != nil {
		return writeStorageError(c, "list", err)
	}
	s.metrics.IncList()
	return c.JSON(http.StatusOK, items)
}

func (s *apiServer) handleMutation(op raft.OpType) echo.HandlerFunc {
	return func(c echo.Context) error {
		var req mutationRequest
		if err := decodeStrictJSON(c.Response(), c.Request(), MaxBodyBytes, &req); err != nil {
			return c.JSON(http.StatusBadRequest, errorResponse{Error: "bad json: " + err.Error()})
		}
		if err := validateKey(req.Key); err != nil {
			return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
		}
		entry := raft.Entry{Op: op, Key: req.Key}
		if op == raft.OpSet {
			if req.Val == nil {
				return c.JSON(http.StatusBadRequest, errorResponse{Error: "missing required field: val"})
			}
			if err := validateVal(*req.Val); err != nil {
				return c.JSON(http.StatusBadRequest, errorResponse{Error: err.Error()})
			}
			entry.Val = *req.Val
		}

		idx, err := s.raft.Submit(c.Request().Context(), entry)
		if c.Request().Context().Err() != nil {
			return c.NoContent(statusClientClosedRequest)
		}
		if err != nil {
			return s.writeRaftError(c, err)
		}

		resp := mutationResponse{OK: true, Idx: idx, Key: entry.Key}
		if op == raft.OpSet {
			s.metrics.IncSet()
			resp.Val = &entry.Val
		} else {
			s.metrics.IncDel()
		}
		return c.JSON(http.StatusOK, resp)
	}
}

// --- Snapshot administration ---

func (s *apiServer) handleSnapshot(c echo.Context) error {
	if s.raft.Status().Role != raft.Leader {
		return s.writeRaftError(c, raft.ErrNotLeader)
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
	if s.raft.Status().Role != raft.Leader {
		return s.writeRaftError(c, raft.ErrNotLeader)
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
