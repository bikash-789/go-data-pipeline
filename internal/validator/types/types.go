package types

import "modern-data-quality-pipeline/internal/domain"

type ValidationError struct {
	RecordIndex int
	Field       string
	Rule        string
	Message     string
}

type Rule interface {
	Name() string
	Validate(record domain.Record) []ValidationError
}
