package rules

import (
	"regexp"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/internal/validator/types"
)

type CustomerRequiredFieldsRule struct{}

func NewCustomerRequiredFieldsRule() *CustomerRequiredFieldsRule {
	return &CustomerRequiredFieldsRule{}
}

func (r *CustomerRequiredFieldsRule) Name() string {
	return "customer_required_fields"
}

func (r *CustomerRequiredFieldsRule) Validate(record domain.Record) []types.ValidationError {
	customer, ok := record.(*entity.Customer)
	if !ok {
		return []types.ValidationError{
			{
				Field:   "type",
				Rule:    r.Name(),
				Message: "expected Customer record type",
			},
		}
	}

	var errors []types.ValidationError

	if customer.CustomerID() == "" {
		errors = append(errors, types.ValidationError{
			Field:   "CustomerID",
			Rule:    r.Name(),
			Message: "CustomerID is required",
		})
	}

	return errors
}

type ValidEmailRule struct {
	emailRegex *regexp.Regexp
}

func NewValidEmailRule() *ValidEmailRule {
	return &ValidEmailRule{
		emailRegex: regexp.MustCompile(constants.EmailPattern),
	}
}

func (r *ValidEmailRule) Name() string {
	return "valid_email"
}

func (r *ValidEmailRule) Validate(record domain.Record) []types.ValidationError {
	customer, ok := record.(*entity.Customer)
	if !ok {
		return nil
	}

	email := customer.Email()
	if email == "" {
		return nil
	}

	if !r.emailRegex.MatchString(email) {
		return []types.ValidationError{
			{
				Field:   "Email",
				Rule:    r.Name(),
				Message: "invalid email format",
			},
		}
	}

	return nil
}
