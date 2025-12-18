package mapper

import (
	"fmt"
	"time"

	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/pkg/typeconv"
)

type CustomerMapper struct {
	dateLayout string
}

func NewCustomerMapper() *CustomerMapper {
	return &CustomerMapper{
		dateLayout: "2006-01-02",
	}
}

func (m *CustomerMapper) WithDateLayout(layout string) *CustomerMapper {
	m.dateLayout = layout
	return m
}

func (m *CustomerMapper) Map(row map[string]interface{}) (domain.Record, error) {
	conv := typeconv.NewRowConverter(row).WithDateLayout(m.dateLayout)

	customerID, err := conv.GetString("CustomerID")
	if err != nil {
		return nil, fmt.Errorf("failed to get CustomerID: %w", err)
	}

	customer, err := entity.NewCustomerBuilder().
		SetCustomerID(customerID).
		SetName(conv.GetStringOrDefault("Name", "")).
		SetEmail(conv.GetStringOrDefault("Email", "")).
		SetPhone(conv.GetStringOrDefault("Phone", "")).
		SetCountry(conv.GetStringOrDefault("Country", "Unknown")).
		SetCity(conv.GetStringOrDefault("City", "")).
		SetAddress(conv.GetStringOrDefault("Address", "")).
		SetCreatedAt(conv.GetTimeOrDefault("CreatedAt", time.Now())).
		SetIsActive(conv.GetBoolOrDefault("IsActive", true)).
		SetTotalOrders(conv.GetIntOrDefault("TotalOrders", 0)).
		SetTotalSpent(conv.GetFloatOrDefault("TotalSpent", 0)).
		Build()

	if err != nil {
		return nil, fmt.Errorf("failed to build customer: %w", err)
	}

	return customer, nil
}
