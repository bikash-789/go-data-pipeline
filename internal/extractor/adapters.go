package extractor

import (
	"context"

	"modern-data-quality-pipeline/internal/extractor/api"
	"modern-data-quality-pipeline/internal/extractor/database"
	"modern-data-quality-pipeline/internal/extractor/file"
	"modern-data-quality-pipeline/internal/extractor/webscraper"
)

type csvAdapter struct {
	extractor *file.CSVExtractor
}

type jsonAdapter struct {
	extractor *file.JSONExtractor
}

type mysqlAdapter struct {
	extractor *database.MySQLExtractor
}

type postgresAdapter struct {
	extractor *database.PostgresExtractor
}
type webAdapter struct {
	extractor *webscraper.WebScraperExtractor
}

type apiAdapter struct {
	extractor *api.RESTExtractor
}

func (a *csvAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *csvAdapter) SourceType() SourceType {
	return SourceTypeCSV
}

func (a *jsonAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *jsonAdapter) SourceType() SourceType {
	return SourceTypeJSON
}

func (a *mysqlAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *mysqlAdapter) SourceType() SourceType {
	return SourceTypeMySQL
}

func (a *postgresAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *postgresAdapter) SourceType() SourceType {
	return SourceTypePostgres
}

func (a *apiAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *apiAdapter) SourceType() SourceType {
	return SourceTypeAPI
}

func (a *webAdapter) Extract(ctx context.Context) (*RawData, error) {
	result, err := a.extractor.Extract(ctx)
	if err != nil {
		return nil, err
	}
	return &RawData{
		Headers: result.Headers,
		Rows:    result.Rows,
	}, nil
}

func (a *webAdapter) SourceType() SourceType {
	return SourceTypeWebScrape
}
