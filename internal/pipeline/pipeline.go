package pipeline

import (
	"context"
	"fmt"
	"time"

	"modern-data-quality-pipeline/internal/dlq"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/idempotency"
	"modern-data-quality-pipeline/internal/loader"
	"modern-data-quality-pipeline/internal/transformer"
	"modern-data-quality-pipeline/internal/validator"
	"modern-data-quality-pipeline/pkg/logger"
	"modern-data-quality-pipeline/pkg/metrics"
	"modern-data-quality-pipeline/pkg/retry"
)

type PipelineResult struct {
	ExtractedRows     int
	TransformedRows   int
	ValidRows         int
	LoadedRows        int
	FailedRows        int
	Duration          time.Duration
	ExtractDuration   time.Duration
	TransformDuration time.Duration
	ValidateDuration  time.Duration
	LoadDuration      time.Duration
}

type PipelineConfig struct {
	RunID           string
	Source          string
	DedupeKeyFields []string
	SkipIfCompleted bool
}

type Pipeline struct {
	extractor       extractor.Extractor
	transformer     transformer.Transformer
	validator       validator.Validator
	loader          loader.Loader
	checkpointStore idempotency.CheckpointStore
	dlq             dlq.DeadLetterQueue
	metrics         *metrics.PipelineMetrics
	logger          logger.Logger
	retryConfig     retry.Config
	dedupeKeyFields []string
}

type PipelineBuilder struct {
	pipeline *Pipeline
}

func NewPipelineBuilder(log logger.Logger) *PipelineBuilder {
	return &PipelineBuilder{
		pipeline: &Pipeline{
			logger:      log,
			metrics:     metrics.Global(),
			retryConfig: retry.DefaultConfig(),
		},
	}
}

func (b *PipelineBuilder) WithExtractor(e extractor.Extractor) *PipelineBuilder {
	b.pipeline.extractor = e
	return b
}

func (b *PipelineBuilder) WithTransformer(t transformer.Transformer) *PipelineBuilder {
	b.pipeline.transformer = t
	return b
}

func (b *PipelineBuilder) WithValidator(v validator.Validator) *PipelineBuilder {
	b.pipeline.validator = v
	return b
}

func (b *PipelineBuilder) WithLoader(l loader.Loader) *PipelineBuilder {
	b.pipeline.loader = l
	return b
}

func (b *PipelineBuilder) WithCheckpointStore(cs idempotency.CheckpointStore) *PipelineBuilder {
	b.pipeline.checkpointStore = cs
	return b
}

func (b *PipelineBuilder) WithDLQ(d dlq.DeadLetterQueue) *PipelineBuilder {
	b.pipeline.dlq = d
	return b
}

func (b *PipelineBuilder) WithMetrics(m *metrics.PipelineMetrics) *PipelineBuilder {
	b.pipeline.metrics = m
	return b
}

func (b *PipelineBuilder) WithRetryConfig(rc retry.Config) *PipelineBuilder {
	b.pipeline.retryConfig = rc
	return b
}

func (b *PipelineBuilder) WithDedupeKeyFields(fields []string) *PipelineBuilder {
	b.pipeline.dedupeKeyFields = fields
	return b
}

func (b *PipelineBuilder) Build() (*Pipeline, error) {
	if b.pipeline.extractor == nil {
		return nil, fmt.Errorf("extractor is required")
	}
	if b.pipeline.transformer == nil {
		return nil, fmt.Errorf("transformer is required")
	}
	if b.pipeline.loader == nil {
		return nil, fmt.Errorf("loader is required")
	}
	return b.pipeline, nil
}

func (p *Pipeline) Run(ctx context.Context, loadConfig loader.LoadConfig, pipelineConfig PipelineConfig) (*PipelineResult, error) {
	startTime := time.Now()
	result := &PipelineResult{}

	p.metrics.ActivePipelines.Inc()
	defer p.metrics.ActivePipelines.Dec()

	idempotencyKey := idempotency.GenerateKey(pipelineConfig.Source, pipelineConfig.RunID, startTime)
	p.logger.Info("starting pipeline",
		"runID", pipelineConfig.RunID,
		"idempotencyKey", idempotencyKey,
	)

	if p.checkpointStore != nil && pipelineConfig.SkipIfCompleted {
		exists, err := p.checkpointStore.Exists(ctx, idempotencyKey)
		if err != nil {
			p.logger.Warn("failed to check idempotency key", "error", err)
		} else if exists {
			p.logger.Info("pipeline already completed, skipping", "idempotencyKey", idempotencyKey)
			return &PipelineResult{}, nil
		}
	}

	checkpoint := &idempotency.Checkpoint{
		RunID:          pipelineConfig.RunID,
		IdempotencyKey: idempotencyKey,
		State:          idempotency.StateStarted,
		StartedAt:      startTime,
		Metadata:       map[string]any{"source": pipelineConfig.Source},
	}
	p.saveCheckpoint(ctx, checkpoint)

	checkpoint.State = idempotency.StateExtracting
	p.saveCheckpoint(ctx, checkpoint)

	extractTimer := metrics.NewTimer(p.metrics.ExtractionDuration)
	var rawData *extractor.RawData
	var extractErr error

	extractErr = retry.Do(ctx, p.retryConfig, func(ctx context.Context) error {
		var err error
		rawData, err = p.extractor.Extract(ctx)
		if err != nil {
			p.metrics.RetriesTotal.Inc()
			return err
		}
		return nil
	})

	extractTimer.ObserveDuration()
	p.metrics.ExtractionsTotal.Inc()

	if extractErr != nil {
		p.metrics.ExtractionsFailed.Inc()
		p.metrics.RetriesFailed.Inc()
		p.markFailed(ctx, checkpoint, extractErr)
		p.sendToDLQ(ctx, pipelineConfig.RunID, -1, nil, dlq.ReasonExtractionFailed, extractErr)
		return nil, fmt.Errorf("extraction failed after retries: %w", extractErr)
	}

	p.metrics.RetriesSuccess.Inc()
	p.metrics.RecordsExtracted.Add(int64(len(rawData.Rows)))
	result.ExtractedRows = len(rawData.Rows)
	result.ExtractDuration = extractTimer.ObserveDuration()

	dedupeKeyFields := pipelineConfig.DedupeKeyFields
	if len(dedupeKeyFields) == 0 {
		dedupeKeyFields = p.dedupeKeyFields
	}

	if len(dedupeKeyFields) > 0 {
		dedupeResult := idempotency.DeduplicateRecords(rawData.Rows, dedupeKeyFields)
		p.logger.Info("deduplication completed",
			"original", len(rawData.Rows),
			"unique", len(dedupeResult.UniqueRecords),
			"duplicates", dedupeResult.DuplicateCount,
		)
		rawData.Rows = dedupeResult.UniqueRecords
	}

	checkpoint.State = idempotency.StateTransforming
	checkpoint.TotalRecords = len(rawData.Rows)
	p.saveCheckpoint(ctx, checkpoint)

	transformTimer := metrics.NewTimer(p.metrics.TransformationDuration)
	records, transformErr := p.transformer.Transform(ctx, rawData)
	transformTimer.ObserveDuration()
	p.metrics.TransformationsTotal.Inc()

	if transformErr != nil {
		p.metrics.TransformationsFailed.Inc()
		p.markFailed(ctx, checkpoint, transformErr)
		return nil, fmt.Errorf("transformation failed: %w", transformErr)
	}

	p.metrics.RecordsTransformed.Add(int64(len(records)))
	result.TransformedRows = len(records)
	result.TransformDuration = transformTimer.ObserveDuration()

	checkpoint.State = idempotency.StateValidating
	p.saveCheckpoint(ctx, checkpoint)

	validateTimer := metrics.NewTimer(p.metrics.ValidationDuration)
	validRecords := records
	if p.validator != nil {
		validationResult, valErr := p.validator.Validate(ctx, records)
		if valErr != nil {
			p.metrics.ValidationsFailed.Inc()
			p.markFailed(ctx, checkpoint, valErr)
			return nil, fmt.Errorf("validation failed: %w", valErr)
		}

		validRecords = validationResult.ValidRecords
		result.FailedRows = validationResult.InvalidCount

		for _, vErr := range validationResult.Errors {
			p.metrics.RecordsFailed.Inc()
			p.sendToDLQ(ctx, pipelineConfig.RunID, vErr.RecordIndex, nil, dlq.ReasonValidationFailed,
				fmt.Errorf("field: %s, rule: %s, message: %s", vErr.Field, vErr.Rule, vErr.Message))
		}
	}
	validateTimer.ObserveDuration()
	p.metrics.ValidationsTotal.Inc()
	p.metrics.RecordsValidated.Add(int64(len(validRecords)))
	result.ValidRows = len(validRecords)
	result.ValidateDuration = validateTimer.ObserveDuration()

	checkpoint.State = idempotency.StateLoading
	p.saveCheckpoint(ctx, checkpoint)

	loadTimer := metrics.NewTimer(p.metrics.LoadDuration)
	var loadResult *loader.LoadResult
	var loadErr error

	loadErr = retry.Do(ctx, p.retryConfig, func(ctx context.Context) error {
		var err error
		loadResult, err = p.loader.Load(ctx, validRecords, loadConfig)
		if err != nil {
			p.metrics.RetriesTotal.Inc()
			return err
		}
		return nil
	})

	loadTimer.ObserveDuration()
	p.metrics.LoadsTotal.Inc()

	if loadErr != nil {
		p.metrics.LoadsFailed.Inc()
		p.metrics.RetriesFailed.Inc()
		p.markFailed(ctx, checkpoint, loadErr)
		p.sendToDLQ(ctx, pipelineConfig.RunID, -1, nil, dlq.ReasonLoadFailed, loadErr)
		return nil, fmt.Errorf("loading failed after retries: %w", loadErr)
	}

	p.metrics.RetriesSuccess.Inc()
	p.metrics.RecordsLoaded.Add(int64(loadResult.RowsLoaded))
	result.LoadedRows = loadResult.RowsLoaded
	result.LoadDuration = loadTimer.ObserveDuration()

	checkpoint.State = idempotency.StateCompleted
	checkpoint.ProcessedRecords = result.LoadedRows
	p.saveCheckpoint(ctx, checkpoint)

	if p.checkpointStore != nil {
		p.checkpointStore.MarkCompleted(ctx, pipelineConfig.RunID)
	}

	result.Duration = time.Since(startTime)
	p.logger.Info("pipeline completed",
		"duration", result.Duration,
		"extracted", result.ExtractedRows,
		"loaded", result.LoadedRows,
		"failed", result.FailedRows,
	)

	return result, nil
}

func (p *Pipeline) saveCheckpoint(ctx context.Context, checkpoint *idempotency.Checkpoint) {
	if p.checkpointStore != nil {
		if err := p.checkpointStore.Save(ctx, checkpoint); err != nil {
			p.logger.Warn("failed to save checkpoint", "error", err, "state", checkpoint.State)
		}
	}
}

func (p *Pipeline) markFailed(ctx context.Context, checkpoint *idempotency.Checkpoint, err error) {
	if p.checkpointStore != nil {
		checkpoint.State = idempotency.StateFailed
		checkpoint.ErrorMessage = err.Error()
		p.checkpointStore.Save(ctx, checkpoint)
	}
}

func (p *Pipeline) sendToDLQ(ctx context.Context, runID string, recordIndex int, data map[string]interface{}, reason dlq.FailureReason, err error) {
	if p.dlq != nil {
		record := &dlq.DeadLetterRecord{
			RunID:         runID,
			RecordIndex:   recordIndex,
			OriginalData:  data,
			FailureReason: reason,
			ErrorMessage:  err.Error(),
		}
		if dlqErr := p.dlq.Push(ctx, record); dlqErr != nil {
			p.logger.Warn("failed to push to DLQ", "error", dlqErr)
		} else {
			p.metrics.DLQRecordsTotal.Inc()
		}
	}
}

func (p *Pipeline) GetMetrics() *metrics.MetricsSnapshot {
	return p.metrics.Snapshot()
}

