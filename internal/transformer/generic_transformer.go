package transformer

import (
	"context"

	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/transformer/mapper"
	"modern-data-quality-pipeline/pkg/logger"
)

type GenericTransformer struct {
	mapper      mapper.Mapper
	targetTable string
	logger      logger.Logger
}

func NewGenericTransformer(m mapper.Mapper, targetTable string, log logger.Logger) *GenericTransformer {
	return &GenericTransformer{
		mapper:      m,
		targetTable: targetTable,
		logger:      log,
	}
}

func (t *GenericTransformer) TargetTable() string {
	return t.targetTable
}

func (t *GenericTransformer) Transform(ctx context.Context, data *extractor.RawData) ([]domain.Record, error) {
	t.logger.Info("transforming raw data", "targetTable", t.targetTable, "totalRows", len(data.Rows))

	records := make([]domain.Record, 0, len(data.Rows))
	failedCount := 0

	for i, row := range data.Rows {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		record, err := t.mapper.Map(row)
		if err != nil {
			t.logger.Warn("failed to transform row",
				"rowIndex", i,
				"error", err.Error(),
			)
			failedCount++
			continue
		}

		records = append(records, record)
	}

	t.logger.Info("transformation completed",
		"successCount", len(records),
		"failedCount", failedCount,
	)

	return records, nil
}
