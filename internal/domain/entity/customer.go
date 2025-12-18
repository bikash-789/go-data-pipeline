package entity

import (
	"fmt"
	"modern-data-quality-pipeline/internal/constants"
	"time"
)

type Customer struct {
	customerID  string
	name        string
	email       string
	phone       string
	country     string
	city        string
	address     string
	createdAt   time.Time
	isActive    bool
	totalOrders int
	totalSpent  float64
}

func (c *Customer) CustomerID() string   { return c.customerID }
func (c *Customer) Name() string         { return c.name }
func (c *Customer) Email() string        { return c.email }
func (c *Customer) Phone() string        { return c.phone }
func (c *Customer) Country() string      { return c.country }
func (c *Customer) City() string         { return c.city }
func (c *Customer) Address() string      { return c.address }
func (c *Customer) CreatedAt() time.Time { return c.createdAt }
func (c *Customer) IsActive() bool       { return c.isActive }
func (c *Customer) TotalOrders() int     { return c.totalOrders }
func (c *Customer) TotalSpent() float64  { return c.totalSpent }

func (c *Customer) TableName() string {
	return constants.RawCustomersTable
}

func (c *Customer) Validate() error {
	if c.customerID == "" {
		return fmt.Errorf("customer_id is required")
	}
	return nil
}

type CustomerBuilder struct {
	customer *Customer
}

func NewCustomerBuilder() *CustomerBuilder {
	return &CustomerBuilder{
		customer: &Customer{},
	}
}

func (b *CustomerBuilder) SetCustomerID(id string) *CustomerBuilder {
	b.customer.customerID = id
	return b
}

func (b *CustomerBuilder) SetName(name string) *CustomerBuilder {
	b.customer.name = name
	return b
}

func (b *CustomerBuilder) SetEmail(email string) *CustomerBuilder {
	b.customer.email = email
	return b
}

func (b *CustomerBuilder) SetPhone(phone string) *CustomerBuilder {
	b.customer.phone = phone
	return b
}

func (b *CustomerBuilder) SetCountry(country string) *CustomerBuilder {
	b.customer.country = country
	return b
}

func (b *CustomerBuilder) SetCity(city string) *CustomerBuilder {
	b.customer.city = city
	return b
}

func (b *CustomerBuilder) SetAddress(address string) *CustomerBuilder {
	b.customer.address = address
	return b
}

func (b *CustomerBuilder) SetCreatedAt(t time.Time) *CustomerBuilder {
	b.customer.createdAt = t
	return b
}

func (b *CustomerBuilder) SetIsActive(active bool) *CustomerBuilder {
	b.customer.isActive = active
	return b
}

func (b *CustomerBuilder) SetTotalOrders(count int) *CustomerBuilder {
	b.customer.totalOrders = count
	return b
}

func (b *CustomerBuilder) SetTotalSpent(amount float64) *CustomerBuilder {
	b.customer.totalSpent = amount
	return b
}

func (b *CustomerBuilder) Build() (*Customer, error) {
	if err := b.customer.Validate(); err != nil {
		return nil, fmt.Errorf("customer validation failed: %w", err)
	}
	return b.customer, nil
}
