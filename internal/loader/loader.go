package loader

import (
	"context"

	"modern-data-quality-pipeline/internal/domain"
)

type LoaderType string

const (
	LoaderTypeBigQuery LoaderType = "bigquery"
	LoaderTypePostgres LoaderType = "postgres"
	LoaderTypeDuckDB   LoaderType = "duckdb"
)

func (l LoaderType) String() string {
	return string(l)
}

func (l LoaderType) IsValid() bool {
	switch l {
	case LoaderTypeBigQuery, LoaderTypePostgres, LoaderTypeDuckDB:
		return true
	}
	return false
}

func AllLoaderTypes() []LoaderType {
	return []LoaderType{LoaderTypeBigQuery, LoaderTypePostgres, LoaderTypeDuckDB}
}

type WriteDisposition string

const (
	WriteDispositionAppend   WriteDisposition = "append"
	WriteDispositionTruncate WriteDisposition = "truncate"
	WriteDispositionEmpty    WriteDisposition = "empty"
)

func (w WriteDisposition) String() string {
	return string(w)
}

func (w WriteDisposition) IsValid() bool {
	switch w {
	case WriteDispositionAppend, WriteDispositionTruncate, WriteDispositionEmpty:
		return true
	}
	return false
}

type LoadConfig struct {
	DestinationTable string
	Schema           string
	WriteDisposition WriteDisposition
	BatchSize        int
}

type LoadResult struct {
	RowsLoaded  int
	RowsFailed  int
	Duration    int64
	Destination string
}

type Loader interface {
	Load(ctx context.Context, records []domain.Record, config LoadConfig) (*LoadResult, error)
	LoaderType() LoaderType
	Close() error
}
