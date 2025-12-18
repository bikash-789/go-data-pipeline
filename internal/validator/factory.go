package validator

import (
	"fmt"

	"modern-data-quality-pipeline/internal/entity"
	"modern-data-quality-pipeline/internal/validator/rules"
	"modern-data-quality-pipeline/pkg/logger"
)

type Factory struct {
	logger logger.Logger
}

func NewFactory(log logger.Logger) *Factory {
	return &Factory{
		logger: log,
	}
}

func (f *Factory) Create(entityType entity.EntityType) (Validator, error) {
	chain, err := f.createRuleChain(entityType)
	if err != nil {
		return nil, err
	}

	return NewGenericValidator(chain, f.logger), nil
}

func (f *Factory) createRuleChain(entityType entity.EntityType) (*RuleChain, error) {
	switch entityType {
	case entity.EntityTypeOrder:
		return f.orderRuleChain(), nil
	case entity.EntityTypeCustomer:
		return f.customerRuleChain(), nil
	default:
		return nil, fmt.Errorf("unsupported entity type for validator: %s", entityType)
	}
}

func (f *Factory) orderRuleChain() *RuleChain {
	return NewRuleChain().
		AddRule(rules.NewRequiredFieldsRule()).
		AddRule(rules.NewPositiveQuantityRule()).
		AddRule(rules.NewPositivePriceRule()).
		AddRule(rules.NewValidDateRule())
}

func (f *Factory) customerRuleChain() *RuleChain {
	return NewRuleChain().
		AddRule(rules.NewCustomerRequiredFieldsRule()).
		AddRule(rules.NewValidEmailRule())
}
