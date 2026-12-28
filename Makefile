.PHONY: docker-up docker-down help build run test cluster-start cluster-status cluster-stop cluster-clean open-ui clean

# Default binary name
BIN := nexus-server
DEMO_MEMBERS := node1=127.0.0.1:8001@127.0.0.1:9001,node2=127.0.0.1:8002@127.0.0.1:9002,node3=127.0.0.1:8003@127.0.0.1:9003

# Colors for terminal output
CYAN  := \033[36m
GREEN := \033[32m
YELLOW:= \033[33m
RESET := \033[0m

help: ## Show this help message
	@echo ""
	@echo "$(CYAN)Nexus KV & HashiCorp Raft Cluster Management$(RESET)"
	@echo ""
	@echo "Usage: make $(GREEN)<target>$(RESET)"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  $(GREEN)%-18s$(RESET) %s\n", $$1, $$2}'
	@echo ""

build: ## Build the Nexus server binary with embedded web UI
	@echo "$(CYAN)Building $(BIN)...$(RESET)"
	@go build -o $(BIN) .
	@echo "$(GREEN)Build complete: ./$(BIN)$(RESET)"

run: build ## Run a single-node HashiCorp Raft server on HTTP :8080 / Raft :9080
	@echo "$(GREEN)Starting single-node Nexus Raft node on http://127.0.0.1:8080 (Raft TCP 127.0.0.1:9080)$(RESET)"
	@NODE_ID=node1 HTTP_ADDR=127.0.0.1:8080 RAFT_ADDR=127.0.0.1:9080 DATA_DIR=./data/node1 BOOTSTRAP=true ./$(BIN)

test: ## Run unit and race tests across all packages
	@echo "$(CYAN)Running tests with race detector...$(RESET)"
	@go test -v -race ./...

cluster-start: build ## Start the local 3-node Raft demo cluster (HTTP :8001-8003, Raft :9001-9003)
	@for p in 8001 8002 8003; do \
		if curl -s --max-time 1 "http://127.0.0.1:$$p/healthz" >/dev/null; then \
			echo "Port $$p already in use. Stop the existing demo before starting another."; exit 1; \
		fi; \
	done
	@mkdir -p /tmp/nexus_cluster/node1 /tmp/nexus_cluster/node2 /tmp/nexus_cluster/node3
	@echo "$(GREEN)Launching node1 (HTTP :8001, Raft :9001, bootstrap)...$(RESET)"
	@NEXUS_DEMO=1 NODE_ID=node1 HTTP_ADDR=127.0.0.1:8001 RAFT_ADDR=127.0.0.1:9001 DATA_DIR=/tmp/nexus_cluster/node1 CLUSTER_MEMBERS="$(DEMO_MEMBERS)" BOOTSTRAP=true ./$(BIN) > /tmp/nexus_cluster/node1.log 2>&1 &
	@echo "$(GREEN)Launching node2 (HTTP :8002, Raft :9002)...$(RESET)"
	@NEXUS_DEMO=1 NODE_ID=node2 HTTP_ADDR=127.0.0.1:8002 RAFT_ADDR=127.0.0.1:9002 DATA_DIR=/tmp/nexus_cluster/node2 CLUSTER_MEMBERS="$(DEMO_MEMBERS)" BOOTSTRAP=false ./$(BIN) > /tmp/nexus_cluster/node2.log 2>&1 &
	@echo "$(GREEN)Launching node3 (HTTP :8003, Raft :9003)...$(RESET)"
	@NEXUS_DEMO=1 NODE_ID=node3 HTTP_ADDR=127.0.0.1:8003 RAFT_ADDR=127.0.0.1:9003 DATA_DIR=/tmp/nexus_cluster/node3 CLUSTER_MEMBERS="$(DEMO_MEMBERS)" BOOTSTRAP=false ./$(BIN) > /tmp/nexus_cluster/node3.log 2>&1 &
	@for attempt in $$(seq 1 100); do \
		for p in 8001 8002 8003; do \
			if curl -fsS --max-time 1 "http://127.0.0.1:$$p/raft/status" 2>/dev/null | grep -q '"writable":true'; then exit 0; fi; \
		done; sleep 0.1; \
	done; echo "No writable demo leader. Check /tmp/nexus_cluster/node*.log"; exit 1
	@$(MAKE) cluster-status
	@echo ""
	@echo "$(YELLOW)Open http://localhost:8001 in your browser to view the live dashboard!$(RESET)"

cluster-status: ## Check the Raft role, term, indexes, and leader across all 3 nodes
	@echo ""
	@echo "$(CYAN)=== Raft Cluster Health & Roles ===$(RESET)"
	@for p in 8001 8002 8003; do \
		printf "Node on :%s -> " "$$p"; \
		curl -s --connect-timeout 1 http://127.0.0.1:$$p/raft/status 2>/dev/null || echo '{"status":"offline"}'; \
		echo ""; \
	done

cluster-stop: ## Gracefully stop only the local Nexus demo
	@for p in 8001 8002 8003; do \
		url="http://127.0.0.1:$$p/admin"; \
		if [ "$$(curl -fs --max-time 1 "$$url/demo")" = '["8001","8002","8003"]' ]; then \
			curl -fsS --max-time 2 -X POST "$$url/shutdown" || exit 1; \
		fi; \
	done
	@for p in 8001 8002 8003; do \
		for attempt in $$(seq 1 100); do \
			curl -fs --max-time 1 "http://127.0.0.1:$$p/admin/demo" >/dev/null || break; sleep 0.1; \
		done; \
		if curl -fs --max-time 1 "http://127.0.0.1:$$p/admin/demo" >/dev/null; then exit 1; fi; \
	done

cluster-clean: cluster-stop ## Stop cluster and remove all temporary cluster data files
	@rm -rf /tmp/nexus_cluster
	@echo "$(GREEN)Cleaned cluster data in /tmp/nexus_cluster.$(RESET)"

open-ui: ## Open the Web Dashboard in your default browser
	@echo "$(GREEN)Opening http://localhost:8001 in browser...$(RESET)"
	@open http://localhost:8001 || xdg-open http://localhost:8001 || echo "Open http://localhost:8001 in your browser"

clean: cluster-clean ## Clean built binaries and local data files
	@rm -rf $(BIN) nexus-cluster nexus-server data/ wal.log wal.log.db wal.log.db.snap wal.log.raft *.log.snap *.snap.tmp
	@echo "$(GREEN)Clean complete.$(RESET)"

docker-up: ## Start the 3-node cluster using Docker Compose
	@echo "$(CYAN)Building and starting Nexus cluster with Docker Compose...$(RESET)"
	@docker compose up -d --build
	@echo "$(GREEN)Cluster launched via Docker Compose!$(RESET)"
	@echo "$(YELLOW)Nodes exposed on HTTP :8001-:8003 (Raft TCP :9001-:9003 internal). Open http://localhost:8001$(RESET)"

docker-down: ## Stop Docker Compose cluster and remove containers
	@echo "$(YELLOW)Stopping Docker Compose cluster...$(RESET)"
	@docker compose down
	@echo "$(GREEN)Docker containers stopped.$(RESET)"
