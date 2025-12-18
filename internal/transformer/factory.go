package transformer

import (
	"fmt"

	"modern-data-quality-pipeline/internal/entity"
	"modern-data-quality-pipeline/internal/transformer/mapper"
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

func (f *Factory) Create(config entity.EntityConfig) (Transformer, error) {
	m, err := f.createMapper(config.Type)
	if err != nil {
		return nil, err
	}

	targetTable := config.TargetTable
	if targetTable == "" {
		targetTable = f.defaultTargetTable(config.Type)
	}

	return NewGenericTransformer(m, targetTable, f.logger), nil
}

func (f *Factory) createMapper(entityType entity.EntityType) (mapper.Mapper, error) {
	switch entityType {
	case entity.EntityTypeOrder:
		return mapper.NewOrderMapper(), nil
	case entity.EntityTypeCustomer:
		return mapper.NewCustomerMapper(), nil
	default:
		return nil, fmt.Errorf("unsupported entity type for transformer: %s", entityType)
	}
}

func (f *Factory) defaultTargetTable(entityType entity.EntityType) string {
	switch entityType {
	case entity.EntityTypeOrder:
		return "raw_orders"
	case entity.EntityTypeCustomer:
		return "raw_customers"
	case entity.EntityTypeProduct:
		return "raw_products"
	default:
		return "raw_data"
	}
}
