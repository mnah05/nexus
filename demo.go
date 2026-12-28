package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"syscall"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/consensus"
)

var demoPorts = []string{"8001", "8002", "8003"}

var demoMembers = []consensus.Member{
	{ID: "node1", HTTPAddr: "127.0.0.1:8001", RaftAddr: "127.0.0.1:9001"},
	{ID: "node2", HTTPAddr: "127.0.0.1:8002", RaftAddr: "127.0.0.1:9002"},
	{ID: "node3", HTTPAddr: "127.0.0.1:8003", RaftAddr: "127.0.0.1:9003"},
}

func demoConfig(cfg consensus.Config) bool {
	if len(cfg.Members) != len(demoMembers) {
		return false
	}
	expectedDir := "/tmp/nexus_cluster/" + cfg.NodeID
	if cfg.DataDir != expectedDir {
		return false
	}
	for _, want := range demoMembers {
		got, ok := consensus.MemberByID(cfg.Members, want.ID)
		if !ok || got != want {
			return false
		}
	}
	self, ok := consensus.MemberByID(demoMembers, cfg.NodeID)
	return ok && cfg.HTTPAddr == self.HTTPAddr && cfg.RaftAddr == self.RaftAddr
}

func replaceEnv(existing []string, updates map[string]string) []string {
	remaining := maps.Clone(updates)
	result := make([]string, 0, len(existing)+len(remaining))
	for _, entry := range existing {
		key, _, _ := strings.Cut(entry, "=")
		if value, ok := remaining[key]; ok {
			result = append(result, key+"="+value)
			delete(remaining, key)
			continue
		}
		result = append(result, entry)
	}
	for key, value := range remaining {
		result = append(result, key+"="+value)
	}
	return result
}

func demoHandler(baseHandler http.Handler, cfg consensus.Config, shutdownSignal chan<- os.Signal, restartSignal chan<- struct{}) http.Handler {
	adminHandler := http.NewServeMux()
	adminHandler.HandleFunc("GET /admin/demo", func(w http.ResponseWriter, r *http.Request) {
		writeDemoJSON(w, http.StatusOK, demoPorts)
	})
	adminHandler.HandleFunc("POST /admin/shutdown", func(w http.ResponseWriter, r *http.Request) {
		writeDemoJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "node shutting down",
		})
		select {
		case shutdownSignal <- syscall.SIGTERM:
		default:
		}
	})
	adminHandler.HandleFunc("POST /admin/restart", func(w http.ResponseWriter, r *http.Request) {
		writeDemoJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "node restarting",
		})
		select {
		case restartSignal <- struct{}{}:
		default:
		}
	})
	adminHandler.HandleFunc("POST /admin/restart-peer", func(w http.ResponseWriter, r *http.Request) {
		restartPeer(w, r, cfg)
	})

	mux := http.NewServeMux()
	mux.Handle("/admin/", internal.CORSMiddleware(adminHandler))
	mux.Handle("/", baseHandler)
	return mux
}

func writeDemoJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func restartPeer(w http.ResponseWriter, r *http.Request, cfg consensus.Config) {
	var request struct {
		Port string `json:"port"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&request); err != nil {
		writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json: " + err.Error()})
		return
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "bad json: trailing data"})
		return
	}
	if !slices.Contains(demoPorts, request.Port) {
		writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "port must be 8001, 8002, or 8003"})
		return
	}
	_, selfPort, _ := net.SplitHostPort(cfg.HTTPAddr)
	if request.Port == selfPort {
		writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "use /admin/restart for the current node"})
		return
	}

	var target consensus.Member
	for _, m := range demoMembers {
		_, p, _ := net.SplitHostPort(m.HTTPAddr)
		if p == request.Port {
			target = m
			break
		}
	}
	if conn, dialErr := net.DialTimeout("tcp", target.HTTPAddr, 150*time.Millisecond); dialErr == nil {
		_ = conn.Close()
		writeDemoJSON(w, http.StatusConflict, map[string]string{"error": "node is already online"})
		return
	}

	if err := startPeerProcess(target); err != nil {
		slog.Error("peer restart failed", "error", err)
		writeDemoJSON(w, http.StatusInternalServerError, map[string]string{"error": "peer restart failed"})
		return
	}
	writeDemoJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "peer restart launched"})
}

func startPeerProcess(target consensus.Member) error {
	targetDir := "/tmp/nexus_cluster/" + target.ID
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	env := replaceEnv(os.Environ(), map[string]string{
		"NODE_ID":         target.ID,
		"HTTP_ADDR":       target.HTTPAddr,
		"RAFT_ADDR":       target.RaftAddr,
		"DATA_DIR":        targetDir,
		"CLUSTER_MEMBERS": consensus.FormatMembers(demoMembers),
		"BOOTSTRAP":       "false",
	})
	stdout, stderr := os.Stdout, os.Stderr
	logPath := fmt.Sprintf("/tmp/nexus_cluster/%s.log", target.ID)
	if logFile, logErr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644); logErr == nil {
		stdout, stderr = logFile, logFile
		defer logFile.Close()
	}
	process, err := os.StartProcess(executable, []string{executable}, &os.ProcAttr{
		Env:   env,
		Files: []*os.File{os.Stdin, stdout, stderr},
	})
	if err != nil {
		return err
	}
	go func() { _, _ = process.Wait() }()
	return nil
}
