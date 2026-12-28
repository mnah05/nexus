// Command nexus-server runs a Nexus key-value and Raft consensus node.
// It handles configuration, recovery, HTTP serving, and graceful shutdown,
// delegating storage and consensus to internal packages.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

func main() {
	initLogger(os.Getenv("LOG_FORMAT"))
	if err := run(); err != nil {
		slog.Error("nexus server failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	basePath, port, membership, err := resolveConfig(os.Args[1:], os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	demo := os.Getenv("NEXUS_DEMO") == "1"
	if demo && !demoConfig(membership, port, basePath) {
		return errors.New("invalid local demo configuration")
	}
	if err := checkFiles(basePath); err != nil {
		return fmt.Errorf("data preflight: %w", err)
	}

	kv, raftNode, err := openServices(basePath, membership)
	if err != nil {
		return err
	}
	slog.Info("recovered Raft",
		"node", membership.ID,
		"peers", membership.Peers,
		"cluster_id", membership.ClusterID,
		"status", raftNode.Status(),
	)

	// Admin controls are local-demo only so the UI can stop and restart nodes
	// to exercise elections without losing state.
	shutdownCh := make(chan os.Signal, 1)
	restartCh := make(chan struct{}, 1)
	signal.Notify(shutdownCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownCh)

	handler := internal.NewRouter(kv, raftNode)
	if demo {
		handler = demoHandler(handler, membership, port, shutdownCh, restartCh)
	}

	host, _, _ := net.SplitHostPort(membership.ID)
	if host == "localhost" {
		host = "127.0.0.1"
	}
	addr := net.JoinHostPort(host, port)
	server := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("nexus kv listening", "addr", addr, "base", basePath, "db", basePath+".db")
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	var restart bool
	select {
	case err := <-serverErr:
		raftNode.Close()
		if closeErr := kv.Close(); closeErr != nil {
			slog.Error("kv close error", "error", closeErr)
		}
		return fmt.Errorf("server error: %w", err)
	case <-restartCh:
		restart = true
	case sig := <-shutdownCh:
		slog.Info("shutdown signal received", "signal", sig.String())
	}

	shutdownGracefully(server, raftNode, kv)
	if restart {
		return reexecSelf()
	}
	return nil
}

func initLogger(format string) {
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	var handler slog.Handler = slog.NewTextHandler(os.Stdout, opts)
	if format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	slog.SetDefault(slog.New(handler))
}

func openServices(basePath string, membership raft.Membership) (*internal.KV, *raft.Node, error) {
	kv, err := internal.NewKV(basePath + ".db")
	if err != nil {
		return nil, nil, fmt.Errorf("KV recovery failed: %w", err)
	}

	cfg := raft.Config{
		ID:        membership.ID,
		ClusterID: membership.ClusterID,
		Peers:     membership.Peers,
		StatePath: basePath + ".raft",
	}
	transport := raft.NewHTTPTransport(raft.DefaultRequestTimeout)
	raftNode, err := raft.OpenNode(cfg, kv, transport)
	if err != nil {
		_ = kv.Close()
		return nil, nil, fmt.Errorf("Raft recovery failed: %w", err)
	}

	if err := kv.SetTiming(internal.DefaultSnapshotInterval); err != nil {
		raftNode.Close()
		_ = kv.Close()
		return nil, nil, fmt.Errorf("starting snapshots: %w", err)
	}

	raftNode.Start()
	return kv, raftNode, nil
}

func shutdownGracefully(server *http.Server, raftNode *raft.Node, kv *internal.KV) {
	raftNode.Drain()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		slog.Error("server shutdown error", "error", err)
		_ = server.Close()
	}
	raftNode.Close()
	if err := kv.Close(); err != nil {
		slog.Error("kv close error", "error", err)
	}
	slog.Info("graceful shutdown complete")
}

func reexecSelf() error {
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("node restart failed: %w", err)
	}
	if err := syscall.Exec(executable, os.Args, os.Environ()); err != nil {
		return fmt.Errorf("node restart failed: %w", err)
	}
	return nil
}

func resolveConfig(args []string, env func(string) string) (string, string, raft.Membership, error) {
	if len(args) > 3 {
		return "", "", raft.Membership{}, errors.New("usage: nexus-server [wal [node-id [peers]]]")
	}

	basePath := "wal.log"
	port := env("PORT")
	nodeID := env("NODE_ID")
	peers := env("PEERS")
	if len(args) > 0 && args[0] != "" {
		basePath = args[0]
	}
	if len(args) > 1 {
		nodeID = args[1]
	}
	if len(args) > 2 {
		peers = args[2]
	}
	if port == "" {
		port = "8080"
	}
	if _, err := raft.NewMembership("localhost:"+port, nil); err != nil {
		return "", "", raft.Membership{}, fmt.Errorf("invalid PORT %q", port)
	}
	if nodeID == "" && peers == "" {
		nodeID = "localhost:" + port
	}

	m, err := raft.ParseMembership(nodeID, peers)
	if err != nil {
		return "", "", raft.Membership{}, err
	}
	if _, idPort, err := net.SplitHostPort(m.ID); err != nil || idPort != port {
		return "", "", raft.Membership{}, fmt.Errorf("NODE_ID port %q does not match PORT %q", idPort, port)
	}

	if manifest := env("NEXUS_MEMBERSHIP"); manifest != "" {
		members, err := raft.LoadDeployment(manifest)
		if err != nil {
			return "", "", raft.Membership{}, err
		}
		if members[m.ID].ClusterID != m.ClusterID {
			return "", "", raft.Membership{}, errors.New("local configuration differs from deployment")
		}
	}
	return basePath, port, m, nil
}

// checkFiles rejects partially restored directories and unmigrated legacy data.
// Once both BASE.db and BASE.raft exist, they are authoritative and any legacy
// BASE / BASE.snap files are left untouched.
func checkFiles(base string) error {
	exists := make(map[string]bool, 5)
	var legacyWALSize int64
	for _, suffix := range []string{"", ".snap", ".db", ".raft", ".db.snap"} {
		fi, err := os.Lstat(base + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("expected regular file %s", base+suffix)
		}
		exists[suffix] = true
		if suffix == "" {
			legacyWALSize = fi.Size()
		}
	}

	hasDB, hasRaft := exists[".db"], exists[".raft"]
	hasLegacy := exists[""] || exists[".snap"]

	switch {
	case hasDB && hasRaft:
		return nil
	case !hasDB && hasRaft && hasLegacy:
		return errors.New("legacy data detected, run nexus-admin migrate offline")
	case hasDB || hasRaft:
		return errors.New("incomplete .db and .raft files, restore complete files")
	case exists[".db.snap"]:
		return errors.New("orphan backup file, restore complete .db and .raft files")
	case exists[".snap"] || legacyWALSize > 0:
		return errors.New("legacy data detected, run nexus-admin migrate offline")
	default:
		return nil
	}
}
