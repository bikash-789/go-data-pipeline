package validator

import (
	"context"

	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/pkg/logger"
)

type GenericValidator struct {
	chain  *RuleChain
	logger logger.Logger
}

func NewGenericValidator(chain *RuleChain, log logger.Logger) *GenericValidator {
	return &GenericValidator{
		chain:  chain,
		logger: log,
	}
}

func (v *GenericValidator) Validate(ctx context.Context, records []domain.Record) (*ValidationResult, error) {
	v.logger.Info("validating records", "count", len(records))

	result := &ValidationResult{
		IsValid:      true,
		Errors:       make([]ValidationError, 0),
		ValidRecords: make([]domain.Record, 0, len(records)),
		TotalCount:   len(records),
	}

	for i, record := range records {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		errors := v.chain.ValidateRecord(i, record)
		if len(errors) > 0 {
			result.Errors = append(result.Errors, errors...)
			result.InvalidCount++
			result.IsValid = false
		} else {
			result.ValidRecords = append(result.ValidRecords, record)
			result.ValidCount++
		}
	}

	v.logger.Info("validation completed",
		"validCount", result.ValidCount,
		"invalidCount", result.InvalidCount,
	)

	return result, nil
}
