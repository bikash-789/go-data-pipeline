package extractor

import (
	"fmt"

	"modern-data-quality-pipeline/internal/extractor/api"
	"modern-data-quality-pipeline/internal/extractor/database"
	"modern-data-quality-pipeline/internal/extractor/file"
	"modern-data-quality-pipeline/internal/extractor/webscraper"
	"modern-data-quality-pipeline/pkg/logger"
)

type Factory struct {
	logger logger.Logger
}

func NewFactory(log logger.Logger) *Factory {
	return &Factory{
		logger: log,
	}
}

func (f *Factory) Create(config ExtractorConfig) (Extractor, error) {
	switch config.SourceType {
	case SourceTypeCSV:
		return &csvAdapter{file.NewCSVExtractor(config.FilePath, f.logger)}, nil

	case SourceTypeJSON:
		return &jsonAdapter{file.NewJSONExtractor(config.FilePath, f.logger)}, nil

	case SourceTypeMySQL:
		if config.DBConfig == nil {
			return nil, fmt.Errorf("database config is required for MySQL extractor")
		}
		dbConfig := database.DatabaseConfig{
			Host:     config.DBConfig.Host,
			Port:     config.DBConfig.Port,
			User:     config.DBConfig.User,
			Password: config.DBConfig.Password,
			Database: config.DBConfig.Database,
			Query:    config.DBConfig.Query,
		}
		return &mysqlAdapter{database.NewMySQLExtractor(dbConfig, f.logger)}, nil

	case SourceTypePostgres:
		if config.DBConfig == nil {
			return nil, fmt.Errorf("database config is required for Postgres extractor")
		}
		dbConfig := database.DatabaseConfig{
			Host:     config.DBConfig.Host,
			Port:     config.DBConfig.Port,
			User:     config.DBConfig.User,
			Password: config.DBConfig.Password,
			Database: config.DBConfig.Database,
			Query:    config.DBConfig.Query,
		}
		return &postgresAdapter{database.NewPostgresExtractor(dbConfig, f.logger)}, nil

	case SourceTypeAPI:
		if config.APIConfig == nil {
			return nil, fmt.Errorf("API config is required for API extractor")
		}
		apiConfig := api.APIConfig{
			BaseURL:     config.APIConfig.BaseURL,
			Endpoint:    config.APIConfig.Endpoint,
			Method:      api.HTTPMethod(config.APIConfig.Method),
			Headers:     config.APIConfig.Headers,
			QueryParams: config.APIConfig.QueryParams,
			AuthType:    api.AuthType(config.APIConfig.AuthType),
			AuthToken:   config.APIConfig.AuthToken,
		}
		return &apiAdapter{api.NewRESTExtractor(apiConfig, f.logger)}, nil

	case SourceTypeWebScrape:
		if config.WebConfig == nil {
			return nil, fmt.Errorf("web scraper config is required for web scraper extractor")
		}
		webConfig := webscraper.WebScraperConfig{
			URL:       config.WebConfig.URL,
			Selectors: config.WebConfig.Selectors,
			Timeout:   config.WebConfig.Timeout,
		}
		return &webAdapter{webscraper.NewWebScraperExtractor(webConfig, f.logger)}, nil

	default:
		return nil, fmt.Errorf("unsupported source type: %s", config.SourceType)
	}
}
