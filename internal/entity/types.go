package entity

type EntityType string

const (
	EntityTypeOrder    EntityType = "order"
	EntityTypeCustomer EntityType = "customer"
	EntityTypeProduct  EntityType = "product"
)

func (e EntityType) String() string {
	return string(e)
}

func (e EntityType) IsValid() bool {
	switch e {
	case EntityTypeOrder, EntityTypeCustomer, EntityTypeProduct:
		return true
	}
	return false
}

func AllEntityTypes() []EntityType {
	return []EntityType{EntityTypeOrder, EntityTypeCustomer, EntityTypeProduct}
}

type EntityConfig struct {
	Type        EntityType
	TargetTable string
}
