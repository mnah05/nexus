// Command nexus-server runs a Nexus key-value and HashiCorp Raft consensus node.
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
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/consensus"
)

const (
	kvDBFile = "kv.db"
)

func main() {
	initLogger(os.Getenv("LOG_FORMAT"))
	if err := run(); err != nil {
		slog.Error("nexus server failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := resolveConfig(os.Args[1:], os.Getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}

	demo := os.Getenv("NEXUS_DEMO") == "1"
	if demo && !demoConfig(cfg) {
		return errors.New("invalid local demo configuration")
	}
	if err := checkDataDir(cfg.DataDir); err != nil {
		return fmt.Errorf("data preflight: %w", err)
	}

	kv, raftNode, err := openServices(cfg)
	if err != nil {
		return err
	}
	slog.Info("initialized HashiCorp Raft",
		"node", cfg.NodeID,
		"http_addr", cfg.HTTPAddr,
		"raft_addr", cfg.RaftAddr,
		"data_dir", cfg.DataDir,
		"bootstrap", cfg.Bootstrap,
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
		handler = demoHandler(handler, cfg, shutdownCh, restartCh)
	}

	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		slog.Info("nexus kv listening", "addr", cfg.HTTPAddr, "raft_addr", cfg.RaftAddr, "data_dir", cfg.DataDir)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
	}()

	var restart bool
	select {
	case err := <-serverErr:
		_ = raftNode.Close()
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

func openServices(cfg consensus.Config) (*internal.KV, *consensus.Node, error) {
	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, nil, fmt.Errorf("create data dir: %w", err)
	}

	// Rebuild local KV state cleanly from Raft snapshots and committed log replay.
	kvPath := filepath.Join(cfg.DataDir, kvDBFile)
	kv, err := internal.NewKVForRecovery(kvPath)
	if err != nil {
		return nil, nil, fmt.Errorf("KV recovery init failed: %w", err)
	}

	raftNode, err := consensus.OpenNode(cfg, kv)
	if err != nil {
		_ = kv.Close()
		return nil, nil, fmt.Errorf("Raft initialization failed: %w", err)
	}

	if err := kv.SetTiming(internal.DefaultSnapshotInterval); err != nil {
		_ = raftNode.Close()
		_ = kv.Close()
		return nil, nil, fmt.Errorf("starting backup snapshots: %w", err)
	}

	return kv, raftNode, nil
}

func shutdownGracefully(server *http.Server, raftNode *consensus.Node, kv *internal.KV) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		slog.Error("server shutdown error", "error", err)
		_ = server.Close()
	}
	if err := raftNode.Close(); err != nil {
		slog.Error("raft close error", "error", err)
	}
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

func resolveConfig(args []string, env func(string) string) (consensus.Config, error) {
	if len(args) > 1 {
		return consensus.Config{}, errors.New("usage: nexus-server [data-dir]")
	}

	nodeID := strings.TrimSpace(env("NODE_ID"))
	if nodeID == "" {
		nodeID = "node1"
	}

	httpAddr := strings.TrimSpace(env("HTTP_ADDR"))
	if httpAddr == "" {
		port := strings.TrimSpace(env("PORT"))
		if port == "" {
			port = "8080"
		}
		httpAddr = net.JoinHostPort("127.0.0.1", port)
	}
	if err := consensus.ValidateAddr(httpAddr); err != nil {
		return consensus.Config{}, fmt.Errorf("invalid HTTP_ADDR %q: %w", httpAddr, err)
	}

	raftAddr := strings.TrimSpace(env("RAFT_ADDR"))
	if raftAddr == "" {
		host, portStr, _ := net.SplitHostPort(httpAddr)
		portNum, _ := strconv.Atoi(portStr)
		raftPort := portNum + 1000
		if raftPort > 65535 {
			raftPort = 9080
		}
		raftAddr = net.JoinHostPort(host, strconv.Itoa(raftPort))
	}
	if err := consensus.ValidateAddr(raftAddr); err != nil {
		return consensus.Config{}, fmt.Errorf("invalid RAFT_ADDR %q: %w", raftAddr, err)
	}

	advertiseAddr := strings.TrimSpace(env("ADVERTISE_ADDR"))
	if advertiseAddr == "" {
		advertiseAddr = raftAddr
	}
	if err := consensus.ValidateAddr(advertiseAddr); err != nil {
		return consensus.Config{}, fmt.Errorf("invalid ADVERTISE_ADDR %q: %w", advertiseAddr, err)
	}

	dataDir := strings.TrimSpace(env("DATA_DIR"))
	if len(args) == 1 && strings.TrimSpace(args[0]) != "" {
		dataDir = strings.TrimSpace(args[0])
	}
	if dataDir == "" {
		dataDir = filepath.Join("data", nodeID)
	}

	bootstrap := false
	switch strings.ToLower(strings.TrimSpace(env("BOOTSTRAP"))) {
	case "true", "1", "yes":
		bootstrap = true
	case "", "false", "0", "no":
	default:
		return consensus.Config{}, fmt.Errorf("invalid BOOTSTRAP value %q", env("BOOTSTRAP"))
	}

	var members []consensus.Member
	var err error
	if manifest := strings.TrimSpace(env("NEXUS_MEMBERSHIP")); manifest != "" {
		members, err = consensus.LoadDeployment(manifest)
		if err != nil {
			return consensus.Config{}, err
		}
	} else if raw := strings.TrimSpace(env("CLUSTER_MEMBERS")); raw != "" {
		members, err = consensus.ParseMembers(raw)
		if err != nil {
			return consensus.Config{}, err
		}
	} else {
		members = []consensus.Member{{
			ID:       nodeID,
			HTTPAddr: httpAddr,
			RaftAddr: advertiseAddr,
		}}
		// Single-node default bootstraps automatically on a fresh data directory.
		if strings.TrimSpace(env("BOOTSTRAP")) == "" {
			bootstrap = true
		}
	}

	cfg := consensus.Config{
		NodeID:        nodeID,
		HTTPAddr:      httpAddr,
		RaftAddr:      raftAddr,
		AdvertiseAddr: advertiseAddr,
		DataDir:       dataDir,
		Bootstrap:     bootstrap,
		Members:       members,
	}
	if err := cfg.Validate(); err != nil {
		return consensus.Config{}, err
	}
	return cfg, nil
}

// checkDataDir ensures dataDir is missing or a directory and verifies that
// expected database files, if present, are regular files.
func checkDataDir(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("data dir %s must be a directory", dir)
	}
	for _, name := range []string{kvDBFile, consensus.RaftDBFile, kvDBFile + ".snap"} {
		p := filepath.Join(dir, name)
		fi, err := os.Lstat(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !fi.Mode().IsRegular() {
			return fmt.Errorf("expected regular file %s", p)
		}
	}
	snapDir := filepath.Join(dir, consensus.SnapshotsDir)
	if fi, err := os.Lstat(snapDir); err == nil {
		if !fi.IsDir() {
			return fmt.Errorf("expected directory %s", snapDir)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
