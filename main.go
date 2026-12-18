package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

func main() {
	// Initialize structured logger
	var logHandler slog.Handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	if os.Getenv("LOG_FORMAT") == "json" {
		logHandler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
			Level: slog.LevelInfo,
		})
	}
	logger := slog.New(logHandler)
	slog.SetDefault(logger)

	walPath, port, membership, err := resolveConfig(os.Args[1:], os.Getenv)
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	demo := os.Getenv("NEXUS_DEMO") == "1"
	addr := ":" + port
	if demo {
		if !demoConfig(membership, port, walPath) {
			slog.Error("invalid local demo configuration")
			os.Exit(1)
		}
		addr = "127.0.0.1:" + port
	}
	if err := checkFiles(walPath); err != nil {
		slog.Error("data preflight", "error", err)
		os.Exit(1)
	}
	nodeID := membership.ID
	kv, err := internal.NewKV(walPath)
	if err != nil {
		slog.Error("KV recovery failed", "error", err)
		os.Exit(1)
	}
	cfg := raft.DefaultConfig(nodeID, membership.Peers)
	raftNode, err := raft.OpenNode(context.Background(), nodeID, membership.Peers, kv, raft.NewHTTPTransport(cfg.RequestTimeout), walPath+".raft")
	if err != nil {
		kv.Close()
		slog.Error("Raft recovery failed", "error", err)
		os.Exit(1)
	}
	if err := kv.SetTiming(internal.DefaultSnapshotInterval); err != nil {
		raftNode.Close()
		kv.Close()
		slog.Error("starting snapshots", "error", err)
		os.Exit(1)
	}
	slog.Info("recovered Raft", "node", nodeID, "voters", membership.Voters, "cluster_id", membership.ClusterID, "status", raftNode.Status())

	// Admin controls are intentionally local-demo oriented. They let the UI
	// stop a node to exercise elections and restart it without losing its WAL.
	shutdownSignal := make(chan os.Signal, 1)
	restartSignal := make(chan struct{}, 1)

	server := &http.Server{
		Addr:              addr,
		Handler:           internal.NewRouter(kv, raftNode),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if demo {
		server.Handler = demoHandler(server.Handler, membership, port, shutdownSignal, restartSignal)
	}

	// Channel to catch OS termination signals
	signal.Notify(shutdownSignal, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(shutdownSignal)

	// Start server in background goroutine
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("nexus kv listening", "addr", addr, "wal", walPath)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	raftNode.Run()
	restart := false
	select {
	case err := <-serverErr:
		slog.Error("server error", "error", err)
		raftNode.Close()
		_ = kv.Close()
		os.Exit(1)
	case <-restartSignal:
		restart = true
	case sig := <-shutdownSignal:
		slog.Info("shutdown signal received", "signal", sig.String())
	}

	raftNode.Drain()
	// Graceful shutdown context with 10s timeout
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

	slog.Info("closing KV service and WAL...")
	if err := kv.Close(); err != nil {
		slog.Error("kv close error", "error", err)
	} else {
		slog.Info("KV service closed cleanly")
	}

	slog.Info("graceful shutdown complete")
	if restart {
		executable, err := os.Executable()
		if err == nil {
			err = syscall.Exec(executable, os.Args, os.Environ())
		}
		slog.Error("node restart failed", "error", err)
		os.Exit(1)
	}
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

// A partially restored directory must never be mistaken for a fresh voter.
func checkFiles(path string) error {
	found := 0
	for _, suffix := range []string{"", ".raft", ".raft.log", ".snap"} {
		info, err := os.Lstat(path + suffix)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("expected regular file %s", path+suffix)
		}
		if suffix == ".snap" {
			if found == 0 {
				return errors.New("orphan snapshot, restore complete files or migrate offline")
			}
		} else {
			found++
		}
	}
	if found != 0 && found != 3 {
		return errors.New("incomplete KV and Raft files, restore complete files or migrate offline")
	}
	return nil
}
