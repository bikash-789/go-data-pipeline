package transformer

import (
	"context"

	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/extractor"
)

type Transformer interface {
	Transform(ctx context.Context, data *extractor.RawData) ([]domain.Record, error)
	TargetTable() string
}
