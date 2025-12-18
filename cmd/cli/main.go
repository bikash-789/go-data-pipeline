package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	_ "github.com/lib/pq"
	"go.temporal.io/sdk/client"

	"modern-data-quality-pipeline/internal/config"
	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/dlq"
	"modern-data-quality-pipeline/internal/entity"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/idempotency"
	"modern-data-quality-pipeline/internal/loader"
	"modern-data-quality-pipeline/internal/pipeline"
	"modern-data-quality-pipeline/internal/transformer"
	"modern-data-quality-pipeline/internal/validator"
	"modern-data-quality-pipeline/internal/workflow"
	"modern-data-quality-pipeline/pkg/logger"
	"modern-data-quality-pipeline/pkg/metrics"
)

func main() {
	configPath := flag.String("config", constants.DefaultConfigPath, "path to config file")
	mode := flag.String("mode", string(constants.ExecutionModeLocal), "execution mode: local or temporal")
	runID := flag.String("run-id", "", "unique run ID for idempotency (auto-generated if empty)")
	entityType := flag.String("entity", string(entity.EntityTypeOrder), "entity type: order, customer, product")
	targetTable := flag.String("table", "", "target table name (auto-generated if empty)")
	metricsPort := flag.Int("metrics-port", 0, "port to expose metrics HTTP endpoint (0 to disable)")
	metricsDB := flag.String("metrics-db", "", "PostgreSQL connection string for metrics history")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	executionMode := constants.ExecutionMode(*mode)
	if !executionMode.IsValid() {
		log.Fatalf("invalid execution mode: %s", *mode)
	}

	appLogger := logger.NewSlogLogger(cfg.Logging.Level)
	appLogger.Info("starting data quality pipeline CLI",
		"mode", executionMode,
		"config", *configPath,
		"entityType", *entityType,
	)

	ctx, cancel := context.WithTimeout(context.Background(), constants.DefaultPipelineTimeout)
	defer cancel()

	pipelineRunID := *runID
	if pipelineRunID == "" {
		pipelineRunID = fmt.Sprintf("cli-%d", time.Now().UnixNano())
	}

	if *metricsPort > 0 {
		metricsExporter := metrics.NewHTTPExporter(metrics.Global(), *metricsPort)
		if err := metricsExporter.Start(ctx); err != nil {
			appLogger.Error("failed to start metrics server", "error", err)
		} else {
			appLogger.Info("metrics server started", "port", *metricsPort, "endpoint", fmt.Sprintf("http://localhost:%d/metrics", *metricsPort))
			defer metricsExporter.Stop()
		}
	}

	var metricsRecorder *metrics.MetricsRecorder
	if *metricsDB != "" {
		store, err := metrics.NewPostgresMetricsStore(*metricsDB)
		if err != nil {
			appLogger.Warn("failed to connect to metrics database, continuing without history", "error", err)
		} else {
			metricsRecorder = metrics.NewMetricsRecorder(store, metrics.Global(), pipelineRunID, 5*time.Second)
			if err := metricsRecorder.Start(ctx); err != nil {
				appLogger.Warn("failed to start metrics recorder", "error", err)
			} else {
				appLogger.Info("metrics recorder started", "interval", "5s")
			}
		}
	}

	entityConfig := entity.EntityConfig{
		Type:        entity.EntityType(*entityType),
		TargetTable: *targetTable,
	}

	startTime := time.Now()
	var pipelineErr error

	switch executionMode {
	case constants.ExecutionModeLocal:
		pipelineErr = runLocalPipeline(ctx, cfg, appLogger, pipelineRunID, entityConfig)
	case constants.ExecutionModeTemporal:
		pipelineErr = runTemporalWorkflow(ctx, cfg, appLogger, pipelineRunID, entityConfig)
	}

	if metricsRecorder != nil {
		status := "completed"
		if pipelineErr != nil {
			status = "failed"
		}
		if err := metricsRecorder.Stop(ctx, time.Since(startTime).Milliseconds(), status); err != nil {
			appLogger.Warn("failed to stop metrics recorder", "error", err)
		}
	}

	if pipelineErr != nil {
		log.Fatalf("pipeline failed: %v", pipelineErr)
	}
}

func runLocalPipeline(ctx context.Context, cfg *config.Config, appLogger logger.Logger, runID string, entityConfig entity.EntityConfig) error {
	appLogger.Info("running pipeline locally", "runID", runID, "entityType", entityConfig.Type)

	extractorFactory := extractor.NewFactory(appLogger)
	transformerFactory := transformer.NewFactory(appLogger)
	validatorFactory := validator.NewFactory(appLogger)
	loaderFactory := loader.NewFactory(appLogger)

	ext, err := extractorFactory.Create(cfg.ToExtractorConfig())
	if err != nil {
		return fmt.Errorf("failed to create extractor: %w", err)
	}

	trans, err := transformerFactory.Create(entityConfig)
	if err != nil {
		return fmt.Errorf("failed to create transformer: %w", err)
	}

	valid, err := validatorFactory.Create(entityConfig.Type)
	if err != nil {
		return fmt.Errorf("failed to create validator: %w", err)
	}

	ldr, err := loaderFactory.Create(cfg.ToLoaderConfig())
	if err != nil {
		return fmt.Errorf("failed to create loader: %w", err)
	}
	defer ldr.Close()

	builder := pipeline.NewPipelineBuilder(appLogger).
		WithExtractor(ext).
		WithTransformer(trans).
		WithValidator(valid).
		WithLoader(ldr).
		WithDedupeKeyFields([]string{"InvoiceNo", "StockCode", "InvoiceDate"})

	if cfg.Checkpoint != nil && cfg.Checkpoint.Enabled {
		appLogger.Info("enabling checkpoint store", "type", cfg.Checkpoint.Type)
		checkpointStore, err := createCheckpointStore(cfg)
		if err != nil {
			appLogger.Warn("failed to create checkpoint store, continuing without", "error", err)
		} else {
			builder = builder.WithCheckpointStore(checkpointStore)
			appLogger.Info("checkpoint store enabled")
		}
	}

	if cfg.DLQ != nil && cfg.DLQ.Enabled {
		appLogger.Info("enabling dead letter queue", "type", cfg.DLQ.Type)
		deadLetterQueue, err := createDLQ(cfg)
		if err != nil {
			appLogger.Warn("failed to create DLQ, continuing without", "error", err)
		} else {
			builder = builder.WithDLQ(deadLetterQueue)
			appLogger.Info("dead letter queue enabled")
		}
	}

	p, err := builder.Build()
	if err != nil {
		return fmt.Errorf("failed to build pipeline: %w", err)
	}

	pipelineConfig := pipeline.PipelineConfig{
		RunID:           runID,
		Source:          string(cfg.Source.Type),
		SkipIfCompleted: cfg.Checkpoint != nil && cfg.Checkpoint.Enabled,
	}

	result, err := p.Run(ctx, cfg.ToLoadConfig(), pipelineConfig)
	if err != nil {
		return fmt.Errorf("pipeline execution failed: %w", err)
	}

	printResult(result)

	if cfg.Checkpoint != nil && cfg.Checkpoint.Enabled {
		printCheckpointInfo(ctx, cfg, runID)
	}

	if cfg.DLQ != nil && cfg.DLQ.Enabled {
		printDLQInfo(ctx, cfg, runID)
	}

	return nil
}

func createCheckpointStore(cfg *config.Config) (idempotency.CheckpointStore, error) {
	if cfg.Checkpoint.PostgreSQL != nil {
		return idempotency.NewPostgresCheckpointStore(idempotency.PostgresStoreConfig{
			Host:      cfg.Checkpoint.PostgreSQL.Host,
			Port:      cfg.Checkpoint.PostgreSQL.Port,
			User:      cfg.Checkpoint.PostgreSQL.User,
			Password:  cfg.Checkpoint.PostgreSQL.Password,
			Database:  cfg.Checkpoint.PostgreSQL.Database,
			Schema:    cfg.Checkpoint.PostgreSQL.Schema,
			TableName: cfg.Checkpoint.PostgreSQL.Table,
		})
	}
	return idempotency.NewFileCheckpointStore("./data/checkpoints")
}

func createDLQ(cfg *config.Config) (dlq.DeadLetterQueue, error) {
	if cfg.DLQ.PostgreSQL != nil {
		return dlq.NewPostgresDLQ(dlq.PostgresDLQConfig{
			Host:      cfg.DLQ.PostgreSQL.Host,
			Port:      cfg.DLQ.PostgreSQL.Port,
			User:      cfg.DLQ.PostgreSQL.User,
			Password:  cfg.DLQ.PostgreSQL.Password,
			Database:  cfg.DLQ.PostgreSQL.Database,
			Schema:    cfg.DLQ.PostgreSQL.Schema,
			TableName: cfg.DLQ.PostgreSQL.Table,
		})
	}
	return dlq.NewInMemoryDLQ(), nil
}

func printCheckpointInfo(ctx context.Context, cfg *config.Config, runID string) {
	store, err := createCheckpointStore(cfg)
	if err != nil {
		return
	}

	checkpoint, err := store.Load(ctx, runID)
	if err != nil || checkpoint == nil {
		return
	}

	fmt.Println("\n📍 CHECKPOINT INFO")
	fmt.Println("──────────────────────────────────────────")
	fmt.Printf("   Run ID:           %s\n", checkpoint.RunID)
	fmt.Printf("   State:            %s\n", checkpoint.State)
	fmt.Printf("   Processed:        %d / %d records\n", checkpoint.ProcessedRecords, checkpoint.TotalRecords)
	fmt.Printf("   Started:          %s\n", checkpoint.StartedAt.Format(time.RFC3339))
	if checkpoint.CompletedAt != nil {
		fmt.Printf("   Completed:        %s\n", checkpoint.CompletedAt.Format(time.RFC3339))
	}
	fmt.Println("──────────────────────────────────────────")
}

func printDLQInfo(ctx context.Context, cfg *config.Config, runID string) {
	queue, err := createDLQ(cfg)
	if err != nil {
		return
	}

	count, err := queue.Count(ctx)
	if err != nil {
		return
	}

	fmt.Println("\n💀 DEAD LETTER QUEUE")
	fmt.Println("──────────────────────────────────────────")
	fmt.Printf("   Total Failed Records: %d\n", count)
	fmt.Println("──────────────────────────────────────────")
}

func runTemporalWorkflow(ctx context.Context, cfg *config.Config, appLogger logger.Logger, runID string, entityConfig entity.EntityConfig) error {
	appLogger.Info("running pipeline via Temporal workflow", "runID", runID, "entityType", entityConfig.Type)

	temporalClient, err := client.Dial(client.Options{
		HostPort:  cfg.Temporal.HostPort,
		Namespace: cfg.Temporal.Namespace,
	})
	if err != nil {
		return fmt.Errorf("failed to create Temporal client: %w", err)
	}
	defer temporalClient.Close()

	workflowOptions := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("elt-pipeline-%s", runID),
		TaskQueue: cfg.Temporal.TaskQueue,
	}

	workflowInput := workflow.ELTPipelineWorkflowInput{
		SourceType:   cfg.Source.Type,
		FilePath:     cfg.Source.File.Path,
		EntityConfig: entityConfig,
		LoaderType:   cfg.Destination.Type,
		LoaderConfig: cfg.ToLoaderConfig(),
		LoadConfig:   cfg.ToLoadConfig(),
	}

	we, err := temporalClient.ExecuteWorkflow(ctx, workflowOptions, workflow.ELTPipelineWorkflow, workflowInput)
	if err != nil {
		return fmt.Errorf("failed to start workflow: %w", err)
	}

	appLogger.Info("workflow started",
		"workflowID", we.GetID(),
		"runID", we.GetRunID(),
	)

	var output workflow.ELTPipelineWorkflowOutput
	if err := we.Get(ctx, &output); err != nil {
		return fmt.Errorf("workflow execution failed: %w", err)
	}

	appLogger.Info("workflow completed",
		"status", output.Status,
		"message", output.Message,
	)

	if output.PipelineResult != nil {
		printResult(output.PipelineResult)
	}

	return nil
}

func printResult(result *pipeline.PipelineResult) {
	fmt.Println("\n═══════════════════════════════════════════════")
	fmt.Println("        PIPELINE EXECUTION RESULT")
	fmt.Println("═══════════════════════════════════════════════")
	fmt.Printf("   Extracted Rows:    %d\n", result.ExtractedRows)
	fmt.Printf("   Transformed Rows:  %d\n", result.TransformedRows)
	fmt.Printf("   Valid Rows:        %d\n", result.ValidRows)
	fmt.Printf("   Loaded Rows:       %d\n", result.LoadedRows)
	fmt.Printf("   Failed Rows:       %d\n", result.FailedRows)
	fmt.Println("───────────────────────────────────────────────")
	fmt.Printf("   Extract Duration:   %s\n", result.ExtractDuration)
	fmt.Printf("   Transform Duration: %s\n", result.TransformDuration)
	fmt.Printf("   Validate Duration:  %s\n", result.ValidateDuration)
	fmt.Printf("   Load Duration:      %s\n", result.LoadDuration)
	fmt.Printf("   Total Duration:     %s\n", result.Duration)
	fmt.Println("═══════════════════════════════════════════════")
}

func init() {
	if os.Getenv("CONFIG_PATH") != "" {
		flag.Set("config", os.Getenv("CONFIG_PATH"))
	}
}
