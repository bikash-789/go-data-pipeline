package mapper

import (
	"fmt"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/pkg/typeconv"
)

type OrderMapper struct {
	dateLayout string
}

func NewOrderMapper() *OrderMapper {
	return &OrderMapper{
		dateLayout: constants.DefaultDateLayout,
	}
}

func (m *OrderMapper) WithDateLayout(layout string) *OrderMapper {
	m.dateLayout = layout
	return m
}

func (m *OrderMapper) Map(row map[string]interface{}) (domain.Record, error) {
	conv := typeconv.NewRowConverter(row).WithDateLayout(m.dateLayout)

	invoiceNo, err := conv.GetString("InvoiceNo")
	if err != nil {
		return nil, fmt.Errorf("failed to get InvoiceNo: %w", err)
	}

	stockCode, err := conv.GetString("StockCode")
	if err != nil {
		return nil, fmt.Errorf("failed to get StockCode: %w", err)
	}

	quantity, err := conv.GetInt("Quantity")
	if err != nil {
		return nil, fmt.Errorf("failed to get Quantity: %w", err)
	}

	invoiceDate, err := conv.GetTime("InvoiceDate")
	if err != nil {
		return nil, fmt.Errorf("failed to get InvoiceDate: %w", err)
	}

	unitPrice, err := conv.GetFloat("UnitPrice")
	if err != nil {
		return nil, fmt.Errorf("failed to get UnitPrice: %w", err)
	}

	order, err := entity.NewOrderBuilder().
		SetInvoiceNo(invoiceNo).
		SetStockCode(stockCode).
		SetDescription(conv.GetStringOrDefault("Description", "")).
		SetQuantity(quantity).
		SetInvoiceDate(invoiceDate).
		SetUnitPrice(unitPrice).
		SetCustomerID(conv.GetStringOrDefault("CustomerID", "")).
		SetCountry(conv.GetStringOrDefault("Country", constants.DefaultCountry)).
		Build()

	if err != nil {
		return nil, fmt.Errorf("failed to build order: %w", err)
	}

	return order, nil
}
