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
	"strconv"
	"strings"
	"syscall"
	"time"

	"mnah/nexus/internal"
	"mnah/nexus/internal/raft"
)

var demoPorts = []string{"8001", "8002", "8003"}

func demoConfig(membership raft.Membership, port, path string) bool {
	i := slices.Index(demoPorts, port)
	voters := append([]string{membership.ID}, membership.Peers...)
	slices.Sort(voters)
	return i >= 0 && membership.ID == "localhost:"+port && path == fmt.Sprintf("/tmp/nexus_cluster/n%d.wal", i+1) && slices.Equal(voters, []string{"localhost:8001", "localhost:8002", "localhost:8003"})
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

func demoHandler(baseHandler http.Handler, membership raft.Membership, port string, shutdownSignal chan<- os.Signal, restartSignal chan<- struct{}) http.Handler {
	adminHandler := http.NewServeMux()
	adminHandler.HandleFunc("GET /admin/demo", func(w http.ResponseWriter, r *http.Request) {
		writeDemoJSON(w, http.StatusOK, demoPorts)
	})
	adminHandler.HandleFunc("/admin/shutdown", handleDemoShutdown(shutdownSignal))
	adminHandler.HandleFunc("/admin/restart", handleDemoRestart(restartSignal))
	adminHandler.HandleFunc("/admin/restart-peer", handleDemoRestartPeer(membership, port))

	mux := http.NewServeMux()
	mux.Handle("/admin/", internal.CORSMiddleware(adminHandler))
	mux.Handle("/", baseHandler)
	return mux
}

func requirePost(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodPost {
		return true
	}
	w.Header().Set("Allow", http.MethodPost)
	w.WriteHeader(http.StatusMethodNotAllowed)
	return false
}

func writeDemoJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func handleDemoShutdown(shutdownSignal chan<- os.Signal) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requirePost(w, r) {
			return
		}
		writeDemoJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "node shutting down",
		})
		select {
		case shutdownSignal <- syscall.SIGTERM:
		default:
		}
	}
}

func handleDemoRestart(restartSignal chan<- struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requirePost(w, r) {
			return
		}
		writeDemoJSON(w, http.StatusOK, map[string]any{
			"ok":      true,
			"message": "node restarting",
		})
		select {
		case restartSignal <- struct{}{}:
		default:
		}
	}
}

func handleDemoRestartPeer(membership raft.Membership, port string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !requirePost(w, r) {
			return
		}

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
		portNumber, err := strconv.Atoi(request.Port)
		if err != nil || !slices.Contains(demoPorts, request.Port) {
			writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "port must be 8001, 8002, or 8003"})
			return
		}
		if request.Port == port {
			writeDemoJSON(w, http.StatusBadRequest, map[string]string{"error": "use /admin/restart for the current node"})
			return
		}

		targetAddress := "localhost:" + request.Port
		if connection, dialErr := net.DialTimeout("tcp", targetAddress, 150*time.Millisecond); dialErr == nil {
			_ = connection.Close()
			writeDemoJSON(w, http.StatusConflict, map[string]string{"error": "node is already online"})
			return
		}

		if err := startPeerProcess(membership, targetAddress, request.Port, portNumber); err != nil {
			slog.Error("peer restart failed", "error", err)
			writeDemoJSON(w, http.StatusInternalServerError, map[string]string{"error": "peer restart failed"})
			return
		}
		writeDemoJSON(w, http.StatusOK, map[string]any{"ok": true, "message": "peer restart launched"})
	}
}

func startPeerProcess(membership raft.Membership, targetAddress, targetPort string, portNumber int) error {
	voters := append([]string{membership.ID}, membership.Peers...)
	peers := slices.DeleteFunc(voters, func(id string) bool { return id == targetAddress })
	targetWal := fmt.Sprintf("/tmp/nexus_cluster/n%d.wal", portNumber-8000)
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	env := replaceEnv(os.Environ(), map[string]string{
		"PORT":    targetPort,
		"NODE_ID": targetAddress,
		"PEERS":   strings.Join(peers, ","),
	})
	stdout, stderr := os.Stdout, os.Stderr
	logPath := fmt.Sprintf("/tmp/nexus_cluster/n%d.log", portNumber-8000)
	if logFile, logErr := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644); logErr == nil {
		stdout, stderr = logFile, logFile
		defer logFile.Close()
	}
	process, err := os.StartProcess(executable, []string{executable, targetWal}, &os.ProcAttr{
		Env:   env,
		Files: []*os.File{os.Stdin, stdout, stderr},
	})
	if err != nil {
		return err
	}
	go func() { _, _ = process.Wait() }()
	return nil
}
