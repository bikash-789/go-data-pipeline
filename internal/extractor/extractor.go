package extractor

import (
	"context"
)

type RawData struct {
	Headers []string
	Rows    []map[string]interface{}
}

type Extractor interface {
	Extract(ctx context.Context) (*RawData, error)
	SourceType() SourceType
}
