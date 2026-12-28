package internal

import (
	"log/slog"
	"net/http"
	"strings"

	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"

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

type apiServer struct {
	kv      *KV
	raft    *raft.Node
	metrics *Metrics
}

// NewRouter wires every HTTP endpoint backed by the KV service and recovered Raft node.
func NewRouter(kv *KV, raftNode *raft.Node) http.Handler {
	if kv == nil || raftNode == nil || !raftNode.Ready() {
		panic("NewRouter needs a recovered Raft node and KV")
	}
	s := &apiServer{kv: kv, raft: raftNode, metrics: GlobalMetrics}

	e := echo.New()
	e.HideBanner = true
	e.HidePort = true

	// Run CORS before routing so OPTIONS preflights return 204 and disallowed origins return 403.
	e.Pre(echo.WrapMiddleware(CORSMiddleware))
	e.Use(middleware.RequestID())
	e.Use(middleware.RequestLoggerWithConfig(middleware.RequestLoggerConfig{
		HandleError:  true,
		LogMethod:    true,
		LogURIPath:   true,
		LogRoutePath: true,
		LogStatus:    true,
		LogLatency:   true,
		LogValuesFunc: func(c echo.Context, v middleware.RequestLoggerValues) error {
			status := v.Status
			if status == 0 {
				status = http.StatusOK
			}
			route := v.RoutePath
			if route == "" {
				route = "unmatched"
			}
			s.metrics.RecordRequest(route, status)
			// Don't spam logs for high-frequency polling on healthz/metrics/raft.
			if v.URIPath != "/healthz" && v.URIPath != "/readyz" && v.URIPath != "/metrics" && !strings.HasPrefix(v.URIPath, "/raft/") {
				slog.Info("http request",
					"method", v.Method,
					"path", route,
					"status", status,
					"duration_ms", v.Latency.Milliseconds(),
					"remote", c.Request().RemoteAddr,
				)
			}
			return nil
		},
	}))
	e.Use(middleware.Recover())

	// UI & static assets
	e.Match([]string{http.MethodGet, http.MethodHead}, "/static/*", echo.StaticDirectoryHandler(web.Files, true))
	e.FileFS("/", "index.html", web.Files)

	// Health & observability
	e.GET("/healthz", s.handleHealthz)
	e.GET("/readyz", s.handleReadyz)
	e.GET("/metrics", s.handleMetrics)

	// Raft RPC
	e.GET("/raft/status", s.handleRaftStatus)
	e.POST("/raft/request-vote", s.handleRequestVote)
	e.POST("/raft/append-entries", s.handleAppendEntries)

	// Key-value API
	e.GET("/get", s.handleGet)
	e.GET("/list", s.handleList)
	e.POST("/set", s.handleMutation(raft.OpSet))
	e.POST("/del", s.handleMutation(raft.OpDel))

	// Snapshot administration
	e.POST("/snapshot", s.handleSnapshot)
	e.POST("/config/snapshot", s.handleConfigSnapshot)
	return e
}
