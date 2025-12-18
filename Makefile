.PHONY: help deps build test lint clean
.PHONY: run-local run-production run-temporal run-worker
.PHONY: docker-up docker-down docker-temporal docker-postgres docker-logs
.PHONY: verify query db-shell
.PHONY: dashboard run-with-metrics run-production-metrics dashboard-production start-all stop-all

BINARY_NAME=data-quality-pipeline
WORKER_BINARY=worker
CLI_BINARY=cli
DASHBOARD_BINARY=dashboard
BUILD_DIR=bin
CONFIG_DEV=./config/values-dev.yaml
CONFIG_PROD=./config/values-production.yaml
ENTITY=order
DASHBOARD_PORT=3000
METRICS_PORT=9090
METRICS_DB_URL=postgres://postgres:postgres@localhost:5432/pipeline?sslmode=disable

help:
	@echo "╔══════════════════════════════════════════════════════════════════╗"
	@echo "║       Modern Data Quality Pipeline - Available Commands          ║"
	@echo "╚══════════════════════════════════════════════════════════════════╝"
	@echo ""
	@echo "📦 BUILD & TEST"
	@echo "  make deps          - Download and tidy dependencies"
	@echo "  make build         - Build all binaries"
	@echo "  make test          - Run tests"
	@echo "  make lint          - Run linter"
	@echo "  make clean         - Clean build artifacts and data"
	@echo ""
	@echo "🚀 RUN PIPELINE"
	@echo "  make run-local     - Run pipeline locally with DuckDB (dev)"
	@echo "  make run-production- Run pipeline with PostgreSQL (prod)"
	@echo "  make run-temporal  - Run pipeline via Temporal workflow"
	@echo "  make run-worker    - Start Temporal worker"
	@echo "  make run-with-metrics - Run pipeline with live metrics endpoint"
	@echo "  make run-production-metrics - Run production with metrics history"
	@echo ""
	@echo "📊 DASHBOARD"
	@echo "  make dashboard     - Start dashboard (connects to live metrics)"
	@echo "  make dashboard-production - Start dashboard with PostgreSQL history"
	@echo "  make start-all     - Start Docker + Dashboard (everything)"
	@echo "  make stop-all      - Stop all services"
	@echo ""
	@echo "🐳 DOCKER"
	@echo "  make docker-up     - Start all services (Temporal + PostgreSQL)"
	@echo "  make docker-down   - Stop all services"
	@echo "  make docker-temporal - Start only Temporal"
	@echo "  make docker-postgres - Start only PostgreSQL"
	@echo "  make docker-logs   - View logs from all containers"
	@echo "  make docker-ps     - List running containers"
	@echo ""
	@echo "🔍 VERIFICATION & DEBUGGING"
	@echo "  make verify        - Verify pipeline metrics and data quality"
	@echo "  make query         - Query loaded data"
	@echo "  make db-shell      - Open PostgreSQL shell"
	@echo "  make checkpoint    - View checkpoint status"
	@echo "  make dlq           - View dead letter queue"
	@echo ""
	@echo "⚙️  OPTIONS"
	@echo "  ENTITY=order|customer  - Entity type (default: order)"
	@echo "  CONFIG_DEV=path        - Dev config file"
	@echo "  CONFIG_PROD=path       - Production config file"
	@echo ""
	@echo "📋 EXAMPLES"
	@echo "  make docker-up run-production  - Full production run"
	@echo "  make run-local ENTITY=customer - Run with customer entity"

deps:
	@echo "📦 Downloading dependencies..."
	go mod download
	go mod tidy
	@echo "✅ Dependencies ready"

build: deps
	@echo "🔨 Building binaries..."
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(WORKER_BINARY) ./cmd/worker
	go build -o $(BUILD_DIR)/$(CLI_BINARY) ./cmd/cli
	go build -o $(BUILD_DIR)/verify ./cmd/verify
	go build -o $(BUILD_DIR)/$(DASHBOARD_BINARY) ./cmd/dashboard
	@echo "✅ Build complete: $(BUILD_DIR)/"

run-local: build
	@echo "🚀 Running pipeline locally (DuckDB)..."
	./$(BUILD_DIR)/$(CLI_BINARY) -config=$(CONFIG_DEV) -mode=local -entity=$(ENTITY)

run-production: build
	@echo "🚀 Running pipeline in production mode (PostgreSQL)..."
	./$(BUILD_DIR)/$(CLI_BINARY) -config=$(CONFIG_PROD) -mode=local -entity=$(ENTITY)

run-temporal: build
	@echo "🚀 Running pipeline via Temporal..."
	./$(BUILD_DIR)/$(CLI_BINARY) -config=$(CONFIG_PROD) -mode=temporal -entity=$(ENTITY)

run-worker: build
	@echo "👷 Starting Temporal worker..."
	./$(BUILD_DIR)/$(WORKER_BINARY) -config=$(CONFIG_PROD)

run-with-metrics: build
	@echo "🚀 Running pipeline with metrics endpoint..."
	@echo "📊 Metrics available at http://localhost:$(METRICS_PORT)/metrics"
	./$(BUILD_DIR)/$(CLI_BINARY) -config=$(CONFIG_DEV) -mode=local -entity=$(ENTITY) -metrics-port=$(METRICS_PORT)

dashboard: build
	@echo "📊 Starting metrics dashboard (dev mode)..."
	@echo "🌐 Dashboard: http://localhost:$(DASHBOARD_PORT)"
	@echo "📈 API: http://localhost:$(DASHBOARD_PORT)/api/metrics"
	@echo ""
	@echo "💡 To see real pipeline data, run in another terminal:"
	@echo "   make run-with-metrics"
	@echo ""
	./$(BUILD_DIR)/$(DASHBOARD_BINARY) -port=$(DASHBOARD_PORT) -metrics-url=http://localhost:$(METRICS_PORT)/metrics

dashboard-production: build
	@echo "📊 Starting metrics dashboard (production with history)..."
	@echo "🌐 Dashboard: http://localhost:$(DASHBOARD_PORT)"
	@echo "📜 History: http://localhost:$(DASHBOARD_PORT) → History tab"
	./$(BUILD_DIR)/$(DASHBOARD_BINARY) -port=$(DASHBOARD_PORT) -db="$(METRICS_DB_URL)"

run-production-metrics: build
	@echo "🚀 Running production pipeline with metrics history..."
	@echo "📊 Metrics saved to PostgreSQL for dashboard history"
	./$(BUILD_DIR)/$(CLI_BINARY) -config=$(CONFIG_PROD) -mode=local -entity=$(ENTITY) -metrics-port=$(METRICS_PORT) -metrics-db="$(METRICS_DB_URL)"

start-all: build docker-up
	@echo ""
	@echo "🚀 Starting dashboard in background..."
	@nohup ./$(BUILD_DIR)/$(DASHBOARD_BINARY) -port=$(DASHBOARD_PORT) -db="$(METRICS_DB_URL)" > /tmp/dashboard.log 2>&1 &
	@sleep 2
	@echo ""
	@echo "╔══════════════════════════════════════════════════════════════════╗"
	@echo "║                    ALL SERVICES STARTED                          ║"
	@echo "╚══════════════════════════════════════════════════════════════════╝"
	@echo ""
	@echo "📊 Dashboard:      http://localhost:$(DASHBOARD_PORT)"
	@echo "🔄 Temporal UI:    http://localhost:8080"
	@echo "🐘 PostgreSQL:     localhost:5432"
	@echo ""
	@echo "💡 Run pipeline:   make run-production-metrics"
	@echo "🛑 Stop all:       make stop-all"
	@echo ""

stop-all:
	@echo "🛑 Stopping all services..."
	@pkill -f "bin/dashboard" 2>/dev/null || true
	@$(MAKE) docker-down
	@echo "✅ All services stopped"

test:
	@echo "🧪 Running tests..."
	go test -v -race -cover ./...

test-coverage:
	@echo "📊 Generating coverage report..."
	go test -v -race -coverprofile=coverage.out ./...
	go tool cover -html=coverage.out -o coverage.html
	@echo "✅ Coverage report: coverage.html"

lint:
	@echo "🔍 Running linter..."
	golangci-lint run ./...

clean:
	@echo "🧹 Cleaning up..."
	rm -rf $(BUILD_DIR)
	rm -f coverage.out coverage.html
	rm -f ./data/warehouse.duckdb
	rm -rf ./data/checkpoints
	@echo "✅ Clean complete"

docker-up: docker-temporal docker-postgres
	@echo "✅ All services started"
	@echo ""
	@echo "📊 Services:"
	@echo "   Temporal UI:    http://localhost:8080"
	@echo "   Temporal Server: localhost:7233"
	@echo "   PostgreSQL:      localhost:5432"

docker-down:
	@echo "🛑 Stopping all services..."
	docker compose -f docker/docker-compose-temporal.yaml down
	docker compose -f docker/docker-compose-postgres.yaml down
	@echo "✅ All services stopped"

docker-temporal:
	@echo "🚀 Starting Temporal..."
	docker compose -f docker/docker-compose-temporal.yaml up -d
	@echo "⏳ Waiting for Temporal to be ready..."
	@sleep 10
	@echo "✅ Temporal started"

docker-postgres:
	@echo "🚀 Starting PostgreSQL..."
	docker compose -f docker/docker-compose-postgres.yaml up -d
	@echo "⏳ Waiting for PostgreSQL to be ready..."
	@sleep 5
	@echo "✅ PostgreSQL started"

docker-logs:
	@echo "📋 Container logs (Ctrl+C to exit)..."
	docker compose -f docker/docker-compose-temporal.yaml logs -f &
	docker compose -f docker/docker-compose-postgres.yaml logs -f

docker-ps:
	@echo "📦 Running containers:"
	@docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

verify: build
	@echo "🔍 Verifying pipeline metrics..."
	./$(BUILD_DIR)/verify

query: build
	@echo "📊 Querying data..."
	@go run cmd/verify/main.go

db-shell:
	@echo "🐘 Opening PostgreSQL shell..."
	@docker exec -it data-warehouse-postgres psql -U postgres -d data_warehouse

checkpoint:
	@echo "📍 Checkpoint Status:"
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT run_id, state, processed_records, total_records, started_at, completed_at FROM raw_data.pipeline_checkpoints ORDER BY started_at DESC LIMIT 5;"

dlq:
	@echo "💀 Dead Letter Queue:"
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT failure_reason, COUNT(*) as count FROM raw_data.dead_letter_queue GROUP BY failure_reason;"
	@echo ""
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT id, failure_reason, error_message FROM raw_data.dead_letter_queue LIMIT 5;"

orders-count:
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT COUNT(*) as total_orders FROM raw_data.raw_orders;"

orders-sample:
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT invoice_no, stock_code, description, quantity, unit_price, country FROM raw_data.raw_orders LIMIT 10;"

orders-stats:
	@echo "📊 Order Statistics:"
	@docker exec data-warehouse-postgres psql -U postgres -d data_warehouse -c \
		"SELECT \
			COUNT(*) as total_orders, \
			COUNT(DISTINCT invoice_no) as unique_invoices, \
			COUNT(DISTINCT stock_code) as unique_products, \
			COUNT(DISTINCT customer_id) as unique_customers, \
			COUNT(DISTINCT country) as countries, \
			ROUND(SUM(quantity * unit_price)::numeric, 2) as total_revenue \
		FROM raw_data.raw_orders;"

full-production: docker-up
	@echo "⏳ Waiting for services to stabilize..."
	@sleep 5
	@$(MAKE) run-production
	@echo ""
	@$(MAKE) checkpoint
	@$(MAKE) dlq
