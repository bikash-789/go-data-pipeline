package workflow

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"

	"modern-data-quality-pipeline/internal/entity"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/loader"
	"modern-data-quality-pipeline/internal/pipeline"
	"modern-data-quality-pipeline/internal/transformer"
	"modern-data-quality-pipeline/internal/validator"
	"modern-data-quality-pipeline/pkg/logger"
)

type Activities struct {
	extractorFactory   *extractor.Factory
	transformerFactory *transformer.Factory
	validatorFactory   *validator.Factory
	loaderFactory      *loader.Factory
	logger             logger.Logger
}

func NewActivities(
	ef *extractor.Factory,
	tf *transformer.Factory,
	vf *validator.Factory,
	lf *loader.Factory,
	log logger.Logger,
) *Activities {
	return &Activities{
		extractorFactory:   ef,
		transformerFactory: tf,
		validatorFactory:   vf,
		loaderFactory:      lf,
		logger:             log,
	}
}

type RunPipelineActivityInput struct {
	ExtractorConfig extractor.ExtractorConfig
	EntityConfig    entity.EntityConfig
	LoaderConfig    loader.LoaderConfig
	LoadConfig      loader.LoadConfig
	PipelineConfig  pipeline.PipelineConfig
}

func (a *Activities) RunPipelineActivity(ctx context.Context, input RunPipelineActivityInput) (*pipeline.PipelineResult, error) {
	activityLogger := a.logger.With("activity", "RunPipeline")
	activityLogger.Info("starting pipeline activity",
		"sourceType", input.ExtractorConfig.SourceType,
		"entityType", input.EntityConfig.Type,
		"loaderType", input.LoaderConfig.Type,
	)

	activity.RecordHeartbeat(ctx, "creating extractor")
	ext, err := a.extractorFactory.Create(input.ExtractorConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create extractor: %w", err)
	}

	activity.RecordHeartbeat(ctx, "creating transformer")
	trans, err := a.transformerFactory.Create(input.EntityConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create transformer: %w", err)
	}

	activity.RecordHeartbeat(ctx, "creating validator")
	valid, err := a.validatorFactory.Create(input.EntityConfig.Type)
	if err != nil {
		return nil, fmt.Errorf("failed to create validator: %w", err)
	}

	activity.RecordHeartbeat(ctx, "creating loader")
	ldr, err := a.loaderFactory.Create(input.LoaderConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create loader: %w", err)
	}
	defer ldr.Close()

	pipelineConfig := input.PipelineConfig
	if pipelineConfig.RunID == "" {
		pipelineConfig.RunID = fmt.Sprintf("activity-%d", time.Now().UnixNano())
	}
	if pipelineConfig.Source == "" {
		pipelineConfig.Source = string(input.ExtractorConfig.SourceType)
	}

	p, err := pipeline.NewPipelineBuilder(a.logger).
		WithExtractor(ext).
		WithTransformer(trans).
		WithValidator(valid).
		WithLoader(ldr).
		Build()
	if err != nil {
		return nil, fmt.Errorf("failed to build pipeline: %w", err)
	}

	activity.RecordHeartbeat(ctx, "running pipeline")
	result, err := p.Run(ctx, input.LoadConfig, pipelineConfig)
	if err != nil {
		return nil, fmt.Errorf("pipeline execution failed: %w", err)
	}

	activityLogger.Info("pipeline activity completed",
		"extractedRows", result.ExtractedRows,
		"loadedRows", result.LoadedRows,
		"duration", result.Duration,
	)

	return result, nil
}
