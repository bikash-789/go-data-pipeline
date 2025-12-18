package workflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/entity"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/loader"
	"modern-data-quality-pipeline/internal/pipeline"
)

type ELTPipelineWorkflowInput struct {
	SourceType     extractor.SourceType
	FilePath       string
	DBConfig       *extractor.DatabaseConfig
	APIConfig      *extractor.APIConfig
	WebConfig      *extractor.WebScraperConfig
	EntityConfig   entity.EntityConfig
	LoaderType     loader.LoaderType
	LoaderConfig   loader.LoaderConfig
	LoadConfig     loader.LoadConfig
	PipelineConfig *pipeline.PipelineConfig
}

type ELTPipelineWorkflowOutput struct {
	PipelineResult *pipeline.PipelineResult
	Status         string
	Message        string
}

func ELTPipelineWorkflow(ctx workflow.Context, input ELTPipelineWorkflowInput) (*ELTPipelineWorkflowOutput, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("starting ELT pipeline workflow",
		"sourceType", input.SourceType,
		"entityType", input.EntityConfig.Type,
		"loaderType", input.LoaderType,
	)

	activityOptions := workflow.ActivityOptions{
		StartToCloseTimeout: constants.DefaultPipelineTimeout,
		HeartbeatTimeout:    constants.DefaultHeartbeatTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        time.Second,
			BackoffCoefficient:     2.0,
			MaximumInterval:        time.Minute,
			MaximumAttempts:        3,
			NonRetryableErrorTypes: []string{"ValidationError"},
		},
	}
	ctx = workflow.WithActivityOptions(ctx, activityOptions)

	var activities *Activities

	extractorConfig := extractor.ExtractorConfig{
		SourceType: input.SourceType,
		FilePath:   input.FilePath,
		DBConfig:   input.DBConfig,
		APIConfig:  input.APIConfig,
		WebConfig:  input.WebConfig,
	}

	pipelineConfig := pipeline.PipelineConfig{
		RunID:  fmt.Sprintf("workflow-%s", workflow.GetInfo(ctx).WorkflowExecution.ID),
		Source: string(input.SourceType),
	}
	if input.PipelineConfig != nil {
		pipelineConfig = *input.PipelineConfig
	}

	pipelineInput := RunPipelineActivityInput{
		ExtractorConfig: extractorConfig,
		EntityConfig:    input.EntityConfig,
		LoaderConfig:    input.LoaderConfig,
		LoadConfig:      input.LoadConfig,
		PipelineConfig:  pipelineConfig,
	}

	var pipelineResult *pipeline.PipelineResult
	err := workflow.ExecuteActivity(ctx, activities.RunPipelineActivity, pipelineInput).Get(ctx, &pipelineResult)
	if err != nil {
		logger.Error("pipeline activity failed", "error", err)
		return &ELTPipelineWorkflowOutput{
			Status:  "FAILED",
			Message: err.Error(),
		}, err
	}

	logger.Info("ELT pipeline workflow completed successfully",
		"extractedRows", pipelineResult.ExtractedRows,
		"loadedRows", pipelineResult.LoadedRows,
		"duration", pipelineResult.Duration,
	)

	return &ELTPipelineWorkflowOutput{
		PipelineResult: pipelineResult,
		Status:         "SUCCESS",
		Message:        "Pipeline completed successfully",
	}, nil
}
