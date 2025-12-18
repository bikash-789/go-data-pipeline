package domain

type Record interface {
	TableName() string
	Validate() error
}

