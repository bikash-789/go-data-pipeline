package rules

import (
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/internal/validator/types"
)

type RequiredFieldsRule struct{}

func NewRequiredFieldsRule() *RequiredFieldsRule {
	return &RequiredFieldsRule{}
}

func (r *RequiredFieldsRule) Name() string {
	return "required_fields"
}

func (r *RequiredFieldsRule) Validate(record domain.Record) []types.ValidationError {
	order, ok := record.(*entity.Order)
	if !ok {
		return []types.ValidationError{
			{
				Field:   "record",
				Rule:    r.Name(),
				Message: "record is not an Order type",
			},
		}
	}

	var errors []types.ValidationError

	if order.InvoiceNo == "" {
		errors = append(errors, types.ValidationError{
			Field:   "InvoiceNo",
			Rule:    r.Name(),
			Message: "InvoiceNo is required",
		})
	}

	if order.StockCode == "" {
		errors = append(errors, types.ValidationError{
			Field:   "StockCode",
			Rule:    r.Name(),
			Message: "StockCode is required",
		})
	}

	return errors
}

type PositiveQuantityRule struct{}

func NewPositiveQuantityRule() *PositiveQuantityRule {
	return &PositiveQuantityRule{}
}

func (r *PositiveQuantityRule) Name() string {
	return "positive_quantity"
}

func (r *PositiveQuantityRule) Validate(record domain.Record) []types.ValidationError {
	order, ok := record.(*entity.Order)
	if !ok {
		return nil
	}

	if order.Quantity <= 0 {
		return []types.ValidationError{
			{
				Field:   "Quantity",
				Rule:    r.Name(),
				Message: "Quantity must be positive for a sale",
			},
		}
	}

	return nil
}

type PositivePriceRule struct{}

func NewPositivePriceRule() *PositivePriceRule {
	return &PositivePriceRule{}
}

func (r *PositivePriceRule) Name() string {
	return "positive_price"
}

func (r *PositivePriceRule) Validate(record domain.Record) []types.ValidationError {
	order, ok := record.(*entity.Order)
	if !ok {
		return nil
	}

	if order.UnitPrice < 0 {
		return []types.ValidationError{
			{
				Field:   "UnitPrice",
				Rule:    r.Name(),
				Message: "UnitPrice cannot be negative",
			},
		}
	}

	return nil
}

type ValidDateRule struct{}

func NewValidDateRule() *ValidDateRule {
	return &ValidDateRule{}
}

func (r *ValidDateRule) Name() string {
	return "valid_date"
}

func (r *ValidDateRule) Validate(record domain.Record) []types.ValidationError {
	order, ok := record.(*entity.Order)
	if !ok {
		return nil
	}

	if order.InvoiceDate.IsZero() {
		return []types.ValidationError{
			{
				Field:   "InvoiceDate",
				Rule:    r.Name(),
				Message: "InvoiceDate cannot be zero",
			},
		}
	}

	return nil
}
