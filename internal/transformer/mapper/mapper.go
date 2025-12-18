package mapper

import "modern-data-quality-pipeline/internal/domain"

type Mapper interface {
	Map(row map[string]interface{}) (domain.Record, error)
}

