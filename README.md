# Modern Data Quality Pipeline

A production-ready ELT (Extract-Load-Transform) pipeline built with Go, Temporal, and dbt that ingests e-commerce data, orchestrates workflows with fault tolerance, and transforms data into a Star Schema with rigorous data quality checks.

## Features

- 🚀 **High Performance** - Process 500K+ records in ~18 seconds
- 🔄 **Multiple Data Sources** - CSV, JSON, MySQL, PostgreSQL, REST API, Web Scraping
- 💾 **Multiple Destinations** - BigQuery, PostgreSQL, DuckDB
- 🔁 **Fault Tolerant** - Temporal-based orchestration with automatic retries
- ✅ **Data Quality** - Validation rules with Chain of Responsibility pattern
- 📍 **Checkpointing** - Resume failed pipelines from last checkpoint
- 💀 **Dead Letter Queue** - Capture and inspect failed records
- 📊 **Metrics Dashboard** - Real-time monitoring with historical data
- 🎯 **Type-Safe Enums** - Validated enum types throughout the codebase

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           DATA SOURCES                                       │
├─────────┬─────────┬─────────┬─────────┬─────────┬───────────────────────────┤
│   CSV   │  JSON   │  MySQL  │Postgres │   API   │     Web Scraper           │
└────┬────┴────┬────┴────┬────┴────┬────┴────┬────┴───────────┬───────────────┘
     │         │         │         │         │                 │
     └─────────┴─────────┴─────┬───┴─────────┴─────────────────┘
                               │
                    ┌──────────▼──────────┐
                    │     EXTRACTOR       │ Factory Pattern
                    │   (Configurable)    │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │   DEDUPLICATION     │ Checksum-based
                    │                     │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │    TRANSFORMER      │ Generic + Mappers
                    │   (Raw → Domain)    │
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │     VALIDATOR       │ Chain of Responsibility
                    │   (Rule Chain)      │
                    └──────────┬──────────┘
                               │
              ┌────────────────┼────────────────┐
              │                │                │
      ┌───────▼───────┐ ┌──────▼──────┐ ┌──────▼──────┐
      │  Valid Data   │ │  DLQ Store  │ │ Checkpoint  │
      └───────┬───────┘ └─────────────┘ └─────────────┘
              │
   ┌──────────▼──────────┐
   │       LOADER        │ Factory Pattern
   │  (Configurable)     │
   └──────────┬──────────┘
              │
   ┌──────────┼──────────┬──────────────┐
   │          │          │              │
┌──▼───┐ ┌────▼────┐ ┌───▼────┐ ┌──────▼──────┐
│DuckDB│ │PostgreSQL│ │BigQuery│ │  (Future)   │
└──────┘ └─────────┘ └────────┘ └─────────────┘
              │
   ┌──────────▼──────────┐
   │   METRICS STORE     │ PostgreSQL
   │  (Dashboard History)│
   └─────────────────────┘
```

## Quick Start

### Prerequisites

- Go 1.21+
- Docker & Docker Compose

### 1. Clone and Build

```bash
git clone <repository>
cd ModernDataQualityPipeline
make build
```

### 2. Start Everything

```bash
# Start all services (PostgreSQL + Temporal + Dashboard)
make start-all
```

This starts:
- 📊 **Dashboard**: http://localhost:3000
- 🔄 **Temporal UI**: http://localhost:8080
- 🐘 **PostgreSQL**: localhost:5432

### 3. Run Pipeline with Metrics

```bash
make run-production-metrics
```

### 4. View Dashboard

Open http://localhost:3000 to see:
- **Live View** - Real-time metrics while pipeline runs
- **History Tab** - All past pipeline runs with status

### 5. Stop Everything

```bash
make stop-all
```

## Makefile Commands

```bash
make help  # Show all available commands
```

### Build & Test

| Command | Description |
|---------|-------------|
| `make deps` | Download dependencies |
| `make build` | Build all binaries |
| `make test` | Run tests |
| `make lint` | Run linter |

### Run Pipeline

| Command | Description |
|---------|-------------|
| `make run-local` | Run with DuckDB (dev) |
| `make run-production` | Run with PostgreSQL (prod) |
| `make run-with-metrics` | Run with live metrics endpoint |
| `make run-production-metrics` | Run production with metrics history |
| `make run-temporal` | Run via Temporal workflow |
| `make run-worker` | Start Temporal worker |

### Dashboard

| Command | Description |
|---------|-------------|
| `make dashboard` | Start dashboard (dev mode) |
| `make dashboard-production` | Start dashboard with PostgreSQL history |
| `make start-all` | Start Docker + Dashboard (everything) |
| `make stop-all` | Stop all services |

### Docker Services

| Command | Description |
|---------|-------------|
| `make docker-up` | Start all Docker services |
| `make docker-down` | Stop all services |
| `make docker-temporal` | Start only Temporal |
| `make docker-postgres` | Start only PostgreSQL |
| `make docker-logs` | View container logs |

### Verification

| Command | Description |
|---------|-------------|
| `make verify` | Verify pipeline metrics |
| `make checkpoint` | View checkpoint status |
| `make dlq` | View dead letter queue |
| `make orders-stats` | View order statistics |
| `make db-shell` | Open PostgreSQL shell |

## Project Structure

```
modern-data-quality-pipeline/
├── cmd/
│   ├── worker/           # Temporal worker
│   ├── cli/              # CLI for pipeline execution
│   ├── dashboard/        # Metrics dashboard server
│   └── verify/           # Data verification tool
├── internal/
│   ├── config/           # Configuration management
│   ├── constants/        # Constants and enums
│   │   ├── constants.go  # Application constants
│   │   └── enums.go      # Type-safe enums (LogLevel, ExecutionMode)
│   ├── entity/           # Entity types (order, customer, product)
│   ├── domain/           # Domain models
│   │   └── entity/       # Business entities (Order, Customer)
│   ├── extractor/        # Data extraction
│   │   ├── types.go      # Enums: SourceType, HTTPMethod, AuthType
│   │   ├── file/         # CSV, JSON extractors
│   │   ├── database/     # MySQL, PostgreSQL extractors
│   │   ├── api/          # REST API extractor
│   │   └── webscraper/   # Web scraping extractor
│   ├── transformer/      # Data transformation
│   │   └── mapper/       # Entity mappers (Order, Customer)
│   ├── validator/        # Validation layer
│   │   ├── types/        # Shared types
│   │   └── rules/        # Validation rules
│   ├── loader/           # Data loading
│   │   └── loader.go     # Enums: LoaderType, WriteDisposition
│   ├── pipeline/         # Pipeline orchestration
│   ├── idempotency/      # Checkpoint stores
│   │   └── checkpoint.go # Enum: CheckpointState
│   ├── dlq/              # Dead letter queue
│   │   └── dead_letter_queue.go  # Enum: FailureReason
│   └── workflow/         # Temporal workflows
├── pkg/
│   ├── logger/           # Logging
│   ├── metrics/          # Metrics collection
│   │   ├── metrics.go    # Counters, Gauges, Histograms
│   │   ├── exporter.go   # HTTP, Prometheus, Log exporters
│   │   └── store.go      # PostgreSQL metrics storage
│   ├── retry/            # Retry utilities
│   └── typeconv/         # Type conversion utilities
├── config/               # Configuration files
│   ├── values-dev.yaml   # Development (DuckDB)
│   └── values-production.yaml  # Production (PostgreSQL)
├── docker/               # Docker configurations
│   ├── docker-compose-temporal.yaml
│   ├── docker-compose-postgres.yaml
│   └── init-scripts/     # Database init scripts
├── dbt/                  # dbt transformation models
└── data/                 # Data files
```

## Metrics Dashboard

The dashboard provides real-time monitoring and historical tracking of pipeline executions.

### Live View

- Records extracted/transformed/validated/loaded
- Stage durations (Extract, Transform, Validate, Load)
- Active pipelines count
- DLQ size
- Real-time charts

### History Tab

- All past pipeline runs
- Run ID, status, duration
- Records processed counts
- Success/failure indicators

### API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /api/metrics` | Current metrics snapshot |
| `GET /api/metrics/runs` | Pipeline run history |
| `GET /api/checkpoints` | Checkpoint data |
| `GET /api/health` | Health check with DB status |

## Type-Safe Enums

All enum types include validation methods:

```go
// Example: SourceType enum
type SourceType string

const (
    SourceTypeCSV       SourceType = "csv"
    SourceTypeJSON      SourceType = "json"
    SourceTypeMySQL     SourceType = "mysql"
    SourceTypePostgres  SourceType = "postgres"
    SourceTypeAPI       SourceType = "api"
    SourceTypeWebScrape SourceType = "webscrape"
)

func (s SourceType) IsValid() bool { ... }
func (s SourceType) String() string { ... }
func AllSourceTypes() []SourceType { ... }
```

### Available Enums

| Package | Enum | Values |
|---------|------|--------|
| `extractor` | `SourceType` | csv, json, mysql, postgres, api, webscrape |
| `extractor` | `HTTPMethod` | GET, POST, PUT |
| `extractor` | `AuthType` | "", bearer, basic |
| `loader` | `LoaderType` | bigquery, postgres, duckdb |
| `loader` | `WriteDisposition` | append, truncate, empty |
| `entity` | `EntityType` | order, customer, product |
| `idempotency` | `CheckpointState` | STARTED, EXTRACTING, TRANSFORMING, VALIDATING, LOADING, COMPLETED, FAILED |
| `dlq` | `FailureReason` | EXTRACTION_FAILED, TRANSFORM_FAILED, VALIDATION_FAILED, LOAD_FAILED, MAX_RETRIES_EXCEEDED, UNKNOWN |
| `constants` | `LogLevel` | debug, info, warn, error |
| `constants` | `ExecutionMode` | local, temporal |

## Configuration

### Development (DuckDB)

```yaml
# config/values-dev.yaml
source:
  type: "csv"
  file:
    path: "./data/data.csv"

destination:
  type: "duckdb"
  duckdb:
    file_path: "./data/warehouse.duckdb"
```

### Production (PostgreSQL + Checkpoints + DLQ + Metrics)

```yaml
# config/values-production.yaml
source:
  type: "csv"
  file:
    path: "./data/data.csv"

destination:
  type: "postgres"
  postgresql:
    host: "localhost"
    port: 5432
    user: "postgres"
    password: "postgres"
    database: "data_warehouse"

checkpoint:
  enabled: true
  type: "postgres"
  postgresql:
    host: "localhost"
    port: 5432
    database: "data_warehouse"
    schema: "raw_data"

dlq:
  enabled: true
  type: "postgres"
  postgresql:
    host: "localhost"
    port: 5432
    database: "data_warehouse"
    schema: "raw_data"
```

## SOLID Principles Applied

| Principle | Implementation |
|-----------|----------------|
| **Single Responsibility** | Each component has one job: Extractor extracts, Transformer transforms, etc. |
| **Open/Closed** | Add new sources by implementing `Extractor` interface, no core changes needed |
| **Liskov Substitution** | All extractors/loaders are interchangeable |
| **Interface Segregation** | Small, focused interfaces: `Extractor`, `Transformer`, `Validator`, `Loader` |
| **Dependency Inversion** | Pipeline depends on abstractions, not concrete implementations |

## Design Patterns Used

| Pattern | Location | Purpose |
|---------|----------|---------|
| **Factory** | `extractor/factory.go`, `loader/factory.go`, `transformer/factory.go`, `validator/factory.go` | Create components based on configuration |
| **Strategy** | `extractor/*.go`, `loader/*.go` | Different algorithms for extraction/loading |
| **Builder** | `domain/entity/*.go`, `pipeline/pipeline.go` | Construct complex objects step by step |
| **Chain of Responsibility** | `validator/validator.go` | Process validation rules sequentially |
| **Mapper** | `transformer/mapper/*.go` | Transform raw data to domain objects |
| **Singleton** | `pkg/metrics/metrics.go` | Global metrics instance |

## Adding New Entity Types

To add a new entity (e.g., `Product`):

1. **Add entity constant** in `internal/entity/types.go`:
```go
EntityTypeProduct EntityType = "product"
```

2. **Create domain entity** in `internal/domain/entity/product.go`

3. **Create mapper** in `internal/transformer/mapper/product_mapper.go`

4. **Create validation rules** in `internal/validator/rules/product_rules.go`

5. **Register in factories**:
```go
// transformer/factory.go
case entity.EntityTypeProduct:
    return mapper.NewProductMapper(), nil

// validator/factory.go
case entity.EntityTypeProduct:
    return f.productRuleChain(), nil
```

6. **Run with new entity**:
```bash
make run-local ENTITY=product
```

## Production Features

### Checkpointing

Tracks pipeline state for resumability:
- `STARTED` → `EXTRACTING` → `TRANSFORMING` → `VALIDATING` → `LOADING` → `COMPLETED`
- On failure: `FAILED` with error message
- Stored in PostgreSQL for persistence

```bash
make checkpoint  # View checkpoint status
```

### Dead Letter Queue

Captures failed records for inspection:
- Stores original data
- Records failure reason
- Tracks retry count
- Queryable by run ID

```bash
make dlq  # View DLQ statistics
```

### Metrics & Observability

Built-in metrics with dashboard:
- Records extracted/transformed/validated/loaded
- Stage durations with histograms
- Error counts and retry tracking
- Real-time dashboard with charts
- Historical run tracking in PostgreSQL

```bash
make dashboard-production  # Start dashboard
```

## Docker Services

| Service | Port | Purpose |
|---------|------|---------|
| Dashboard | 3000 | Metrics visualization |
| Temporal Server | 7233 | Workflow orchestration |
| Temporal UI | 8080 | Web interface |
| Temporal PostgreSQL | 5433 | Temporal persistence |
| Data Warehouse PostgreSQL | 5432 | Data storage |

## Performance

| Dataset Size | Duration | Throughput |
|--------------|----------|------------|
| 541K rows | ~18s | ~30K rows/sec |

Breakdown:
- Extract: ~300ms (1.8M rows/sec)
- Transform: ~165ms (3.3M rows/sec)
- Validate: ~3.8s (142K rows/sec)
- Load: ~13s (40K rows/sec)

## Learning Path for Data Engineering

### Phase 1: Foundation ✅
- [x] Go programming
- [x] Design patterns (Factory, Strategy, Builder)
- [x] SOLID principles
- [x] ELT pipeline concepts

### Phase 2: Orchestration ✅
- [x] Temporal workflows
- [x] Retry strategies
- [x] Idempotency & checkpointing
- [x] Dead letter queues

### Phase 3: Observability ✅
- [x] Metrics collection
- [x] Real-time dashboard
- [x] Historical tracking
- [x] Type-safe enums

### Phase 4: Data Modeling (Next)
- [ ] Dimensional modeling with dbt
- [ ] Star schema design
- [ ] Data quality testing with dbt tests
- [ ] Incremental models

### Phase 5: Cloud & Scale
- [ ] BigQuery integration
- [ ] Data partitioning
- [ ] Streaming with Kafka
- [ ] Batch vs streaming

### Phase 6: Advanced
- [ ] Data lakehouse (Delta Lake/Iceberg)
- [ ] Real-time pipelines
- [ ] ML feature stores

## Testing

```bash
make test           # Run all tests
make lint           # Run linter
```

## License

MIT License
