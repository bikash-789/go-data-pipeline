package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"modern-data-quality-pipeline/internal/config"
	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/loader"
	"modern-data-quality-pipeline/internal/transformer"
	"modern-data-quality-pipeline/internal/validator"
	"modern-data-quality-pipeline/internal/workflow"
	"modern-data-quality-pipeline/pkg/logger"
)

func main() {
	configPath := flag.String("config", constants.DefaultConfigPath, "path to config file")
	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}

	appLogger := logger.NewSlogLogger(cfg.Logging.Level)
	appLogger.Info("starting data quality pipeline worker",
		"config", *configPath,
	)

	temporalClient, err := client.Dial(client.Options{
		HostPort:  cfg.Temporal.HostPort,
		Namespace: cfg.Temporal.Namespace,
	})
	if err != nil {
		log.Fatalf("failed to create Temporal client: %v", err)
	}
	defer temporalClient.Close()

	extractorFactory := extractor.NewFactory(appLogger)
	transformerFactory := transformer.NewFactory(appLogger)
	validatorFactory := validator.NewFactory(appLogger)
	loaderFactory := loader.NewFactory(appLogger)

	activities := workflow.NewActivities(
		extractorFactory,
		transformerFactory,
		validatorFactory,
		loaderFactory,
		appLogger,
	)

	w := worker.New(temporalClient, cfg.Temporal.TaskQueue, worker.Options{
		MaxConcurrentActivityExecutionSize:     10,
		MaxConcurrentWorkflowTaskExecutionSize: 10,
	})

	w.RegisterWorkflow(workflow.ELTPipelineWorkflow)
	w.RegisterActivity(activities.RunPipelineActivity)

	appLogger.Info("worker registered",
		"taskQueue", cfg.Temporal.TaskQueue,
	)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		if err := w.Run(worker.InterruptCh()); err != nil {
			log.Fatalf("worker failed: %v", err)
		}
	}()

	appLogger.Info("worker is running, press Ctrl+C to stop")

	<-sigChan
	appLogger.Info("shutting down worker...")
}
