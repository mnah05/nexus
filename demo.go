package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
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
	return i >= 0 && membership.ID == "localhost:"+port && path == fmt.Sprintf("/tmp/nexus_cluster/n%d.wal", i+1) && slices.Equal(membership.Voters, []string{"localhost:8001", "localhost:8002", "localhost:8003"})
}

func replaceEnv(existing []string, updates map[string]string) []string {
	result := make([]string, 0, len(existing)+len(updates))
	for _, entry := range existing {
		key, _, _ := strings.Cut(entry, "=")
		if value, ok := updates[key]; ok {
			result = append(result, key+"="+value)
			delete(updates, key)
			continue
		}
		result = append(result, entry)
	}
	for key, value := range updates {
		result = append(result, key+"="+value)
	}
	return result
}

func demoHandler(baseHandler http.Handler, membership raft.Membership, port string, shutdownSignal chan<- os.Signal, restartSignal chan<- struct{}) http.Handler {
	adminHandler := http.NewServeMux()
	adminHandler.HandleFunc("GET /admin/demo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(demoPorts)
	})
	adminHandler.HandleFunc("/admin/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":      true,
			"message": "node shutting down",
		})
		select {
		case shutdownSignal <- syscall.SIGTERM:
		default:
		}
	})
	adminHandler.HandleFunc("/admin/restart", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":      true,
			"message": "node restarting",
		})
		select {
		case restartSignal <- struct{}{}:
		default:
		}
	})
	adminHandler.HandleFunc("/admin/restart-peer", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		var request struct {
			Port string `json:"port"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1024)).Decode(&request); err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(400)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "bad json: " + err.Error()})
			return
		}
		portNumber, err := strconv.Atoi(request.Port)
		if err != nil || !slices.Contains(demoPorts, request.Port) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "port must be 8001, 8002, or 8003"})
			return
		}
		if request.Port == port {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "use /admin/restart for the current node"})
			return
		}

		targetAddress := "localhost:" + request.Port
		if connection, dialErr := net.DialTimeout("tcp", targetAddress, 150*time.Millisecond); dialErr == nil {
			_ = connection.Close()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusConflict)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "node is already online"})
			return
		}

		peers := slices.DeleteFunc(slices.Clone(membership.Voters), func(id string) bool { return id == targetAddress })
		targetWal := fmt.Sprintf("/tmp/nexus_cluster/n%d.wal", portNumber-8000)
		executable, err := os.Executable()
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			slog.Error("peer restart failed", "error", err)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "peer restart failed"})
			return
		}
		env := replaceEnv(os.Environ(), map[string]string{
			"PORT":    request.Port,
			"NODE_ID": targetAddress,
			"PEERS":   strings.Join(peers, ","),
		})
		process, err := os.StartProcess(executable, []string{executable, targetWal}, &os.ProcAttr{
			Env:   env,
			Files: []*os.File{os.Stdin, os.Stdout, os.Stderr},
		})
		if err != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			slog.Error("peer restart failed", "error", err)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "peer restart failed"})
			return
		}
		go func() { _, _ = process.Wait() }()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "message": "peer restart launched"})
	})
	mux := http.NewServeMux()
	mux.Handle("/admin/", internal.CORSMiddleware(adminHandler))
	mux.Handle("/", baseHandler)
	return mux

}
