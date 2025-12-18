package entity

import (
	"fmt"
	"modern-data-quality-pipeline/internal/constants"
	"time"
)

type Order struct {
	InvoiceNo          string
	StockCode          string
	Description        string
	Quantity           int
	InvoiceDate        time.Time
	UnitPrice          float64
	CustomerID         string
	Country            string
	IngestionTimestamp time.Time
}

func (o *Order) TableName() string {
	return constants.RawOrdersTable
}

func (o *Order) Validate() error {
	if o.InvoiceNo == "" {
		return fmt.Errorf("invoice_no is required")
	}
	if o.StockCode == "" {
		return fmt.Errorf("stock_code is required")
	}
	return nil
}

type OrderBuilder struct {
	order *Order
}

func NewOrderBuilder() *OrderBuilder {
	return &OrderBuilder{
		order: &Order{
			IngestionTimestamp: time.Now().UTC(),
		},
	}
}

func (b *OrderBuilder) SetInvoiceNo(s string) *OrderBuilder {
	b.order.InvoiceNo = s
	return b
}

func (b *OrderBuilder) SetStockCode(s string) *OrderBuilder {
	b.order.StockCode = s
	return b
}

func (b *OrderBuilder) SetDescription(s string) *OrderBuilder {
	b.order.Description = s
	return b
}

func (b *OrderBuilder) SetQuantity(q int) *OrderBuilder {
	b.order.Quantity = q
	return b
}

func (b *OrderBuilder) SetInvoiceDate(t time.Time) *OrderBuilder {
	b.order.InvoiceDate = t
	return b
}

func (b *OrderBuilder) SetUnitPrice(p float64) *OrderBuilder {
	b.order.UnitPrice = p
	return b
}

func (b *OrderBuilder) SetCustomerID(s string) *OrderBuilder {
	b.order.CustomerID = s
	return b
}

func (b *OrderBuilder) SetCountry(s string) *OrderBuilder {
	b.order.Country = s
	return b
}

func (b *OrderBuilder) Build() (*Order, error) {
	if err := b.order.Validate(); err != nil {
		return nil, fmt.Errorf("order validation failed: %w", err)
	}
	return b.order, nil
}
