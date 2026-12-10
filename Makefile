WEB_DIR     := ./web
BIN_DIR     := ./bin
API_MAIN    := ./cmd/api/main.go
WORKER_MAIN := ./cmd/worker/main.go
EVAL_MAIN   := ./cmd/eval/main.go


.PHONY: all help dev worker eval build clean tidy fmt lint test \
        docker-up docker-down docker-logs docker-reset db-shell \
        web-install web-dev web-build web-lint


# Help
all: help

help: ## Show this help message
	@echo "Usage: make [target]"
	@echo ""
	@echo "Available targets:"
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'


# Backend (Go)
dev: ## Run the Go API gateway directly
	GOMEMLIMIT=1800MiB GOGC=150 go run $(API_MAIN)

worker: ## Run the background worker pool daemon
	GOMEMLIMIT=1800MiB GOGC=150 go run $(WORKER_MAIN)

eval: ## Run the benchmark evaluation CLI runner
	go run $(EVAL_MAIN)

build: ## Build all Go binaries (api, worker, eval)
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/api $(API_MAIN)
	go build -o $(BIN_DIR)/worker $(WORKER_MAIN)
	go build -o $(BIN_DIR)/eval $(EVAL_MAIN)
	@echo "Built binaries in $(BIN_DIR)"

clean: ## Clean build artifacts
	rm -rf $(BIN_DIR)

tidy: ## Download and clean up Go modules
	go mod tidy

fmt: ## Format all Go code
	@echo "Formatting Go files..."
	gofmt -s -w .

lint: ## Run Go linters (go vet)
	@echo "Running go vet..."
	go vet ./...

test: ## Run Go tests
	go test -v ./...


# Docker & Database
docker-up: ## Start Postgres and Redis containers in background
	docker compose up -d

docker-down: ## Stop Docker containers
	docker compose down

docker-logs: ## Follow Docker logs
	docker compose logs -f

docker-reset: ## Wipe volumes and re-run migrations fresh
	docker compose down -v
	docker compose up -d

db-shell: ## Open interactive psql shell inside running Postgres container
	docker exec -it echo_postgres psql -U echo_admin -d echo_db


# Frontend (Next.js)
web-install: ## Install frontend dependencies
	cd $(WEB_DIR) && pnpm install

web-dev: ## Run Next.js frontend in development mode
	cd $(WEB_DIR) && pnpm dev

web-build: ## Build Next.js frontend for production
	cd $(WEB_DIR) && pnpm build

web-lint: ## Run ESLint on Next.js frontend
	cd $(WEB_DIR) && pnpm lint
