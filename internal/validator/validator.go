package validator

import (
	"context"

	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/validator/types"
)

type ValidationError = types.ValidationError
type Rule = types.Rule

type ValidationResult struct {
	IsValid      bool
	Errors       []ValidationError
	ValidRecords []domain.Record
	TotalCount   int
	ValidCount   int
	InvalidCount int
}

type Validator interface {
	Validate(ctx context.Context, records []domain.Record) (*ValidationResult, error)
}

type RuleChain struct {
	rules []Rule
}

func NewRuleChain() *RuleChain {
	return &RuleChain{
		rules: make([]Rule, 0),
	}
}

func (c *RuleChain) AddRule(rule Rule) *RuleChain {
	c.rules = append(c.rules, rule)
	return c
}

func (c *RuleChain) ValidateRecord(recordIndex int, record domain.Record) []ValidationError {
	var errors []ValidationError
	for _, rule := range c.rules {
		errs := rule.Validate(record)
		for i := range errs {
			errs[i].RecordIndex = recordIndex
		}
		errors = append(errors, errs...)
	}
	return errors
}
