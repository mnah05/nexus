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

	basePath, port, membership, err := resolveConfig(os.Args[1:], os.Getenv)
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	demo := os.Getenv("NEXUS_DEMO") == "1"
	// Use the advertised interface, keeping local deployments on loopback.
	host, _, _ := net.SplitHostPort(membership.ID)
	if host == "localhost" {
		host = "127.0.0.1"
	}
	addr := net.JoinHostPort(host, port)
	if demo {
		if !demoConfig(membership, port, basePath) {
			slog.Error("invalid local demo configuration")
			os.Exit(1)
		}
	}
	if err := checkFiles(basePath); err != nil {
		slog.Error("data preflight", "error", err)
		os.Exit(1)
	}

	kv, raftNode := mustOpenServices(basePath, membership)
	slog.Info("recovered Raft", "node", membership.ID, "peers", membership.Peers, "cluster_id", membership.ClusterID, "status", raftNode.Status())

	// Admin controls are intentionally local-demo oriented. They let the UI
	// stop a node to exercise elections and restart it without losing its state.
	shutdownSignal := make(chan os.Signal, 1)
	restartSignal := make(chan struct{}, 1)
	server := newHTTPServer(addr, internal.NewRouter(kv, raftNode))
	if demo {
		server.Handler = demoHandler(server.Handler, membership, port, shutdownSignal, restartSignal)
	}

	signal.Notify(shutdownSignal, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownSignal)

	serverErr := make(chan error, 1)
	go func() {
		slog.Info("nexus kv listening", "addr", addr, "base", basePath, "db", basePath+".db")
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	restart := waitForStop(serverErr, restartSignal, shutdownSignal, raftNode, kv)
	shutdownGracefully(server, raftNode, kv)
	if restart {
		reexecSelf()
	}
}

func initLogger(format string) {
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	var handler slog.Handler = slog.NewTextHandler(os.Stdout, opts)
	if format == "json" {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	slog.SetDefault(slog.New(handler))
}

func mustOpenServices(
	basePath string,
	membership raft.Membership,
) (*internal.KV, *raft.Node) {
	kv, err := internal.NewKV(basePath + ".db")

	if err != nil {
		slog.Error("KV recovery failed", "error", err)
		os.Exit(1)
	}

	cfg := raft.Config{
		ID:        membership.ID,
		ClusterID: membership.ClusterID,
		Peers:     membership.Peers,
		StatePath: basePath + ".raft",
	}

	transport := raft.NewHTTPTransport(
		raft.DefaultRequestTimeout,
	)

	raftNode, err := raft.OpenNode(cfg, kv, transport)

	if err != nil {
		kv.Close()

		slog.Error("Raft recovery failed", "error", err)
		os.Exit(1)
	}

	if err := kv.SetTiming(
		internal.DefaultSnapshotInterval,
	); err != nil {
		raftNode.Close()
		kv.Close()

		slog.Error("starting snapshots", "error", err)
		os.Exit(1)
	}

	raftNode.Start()

	return kv, raftNode
}

func newHTTPServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

func waitForStop(serverErr <-chan error, restartSignal <-chan struct{}, shutdownSignal <-chan os.Signal, raftNode *raft.Node, kv *internal.KV) bool {
	select {
	case err := <-serverErr:
		slog.Error("server error", "error", err)
		raftNode.Close()
		if err := kv.Close(); err != nil {
			slog.Error("kv close error", "error", err)
		}
		os.Exit(1)
		return false
	case <-restartSignal:
		return true
	case sig := <-shutdownSignal:
		slog.Info("shutdown signal received", "signal", sig.String())
		return false
	}
}

func shutdownGracefully(server *http.Server, raftNode *raft.Node, kv *internal.KV) {
	raftNode.Drain()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	slog.Info("shutting down HTTP server...")
	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Error("server shutdown error", "error", err)
		_ = server.Close()
	} else {
		slog.Info("HTTP server stopped cleanly")
	}

	raftNode.Close()

	slog.Info("closing KV service...")
	if err := kv.Close(); err != nil {
		slog.Error("kv close error", "error", err)
	} else {
		slog.Info("KV service closed cleanly")
	}

	slog.Info("graceful shutdown complete")
}

func reexecSelf() {
	executable, err := os.Executable()
	if err == nil {
		err = syscall.Exec(executable, os.Args, os.Environ())
	}
	slog.Error("node restart failed", "error", err)
	os.Exit(1)
}

func resolveConfig(args []string, env func(string) string) (string, string, raft.Membership, error) {
	path, port, id, raw := "wal.log", env("PORT"), env("NODE_ID"), env("PEERS")
	if len(args) > 3 {
		return "", "", raft.Membership{}, errors.New("usage: nexus-server [wal [node-id [peers]]]")
	}
	if len(args) > 0 && args[0] != "" {
		path = args[0]
	}
	if len(args) > 1 {
		id = args[1]
	}
	if len(args) > 2 {
		raw = args[2]
	}
	if port == "" {
		port = "8080"
	}
	if _, err := raft.NewMembership("localhost:"+port, nil); err != nil {
		return "", "", raft.Membership{}, fmt.Errorf("invalid PORT %q", port)
	}
	if id == "" && raw == "" {
		id = "localhost:" + port
	}
	m, err := raft.ParseMembership(id, raw)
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
	return path, port, m, nil
}

// A partially restored directory must never be mistaken for a fresh voter,
// and legacy CSV WAL / JSON snapshot data requires explicit offline migration.
// Once both BASE.db and BASE.raft exist, they are authoritative and any legacy
// BASE / BASE.snap files are left untouched.
func checkFiles(base string) error {
	info := make(map[string]os.FileInfo, 5)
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
		info[suffix] = fi
	}

	_, hasLegacyWAL := info[""]
	_, hasLegacySnap := info[".snap"]
	_, hasDB := info[".db"]
	_, hasRaft := info[".raft"]
	_, hasDBSnap := info[".db.snap"]

	if hasDB && hasRaft {
		return nil
	}
	if !hasDB && hasRaft && (hasLegacyWAL || hasLegacySnap) {
		return errors.New("legacy data detected, run nexus-admin migrate offline")
	}
	if hasDB || hasRaft {
		return errors.New("incomplete .db and .raft files, restore complete files")
	}
	if hasDBSnap {
		return errors.New("orphan backup file, restore complete .db and .raft files")
	}
	if hasLegacySnap {
		return errors.New("legacy data detected, run nexus-admin migrate offline")
	}
	if hasLegacyWAL {
		if info[""].Size() == 0 {
			return nil
		}
		return errors.New("legacy data detected, run nexus-admin migrate offline")
	}
	return nil
}
