package loader

import (
	"fmt"

	"modern-data-quality-pipeline/pkg/logger"
)

type LoaderConfig struct {
	Type            LoaderType
	ProjectID       string
	CredentialsPath string
	Host            string
	Port            int
	User            string
	Password        string
	Database        string
	FilePath        string
}

type Factory struct {
	logger logger.Logger
}

func NewFactory(log logger.Logger) *Factory {
	return &Factory{
		logger: log,
	}
}

func (f *Factory) Create(config LoaderConfig) (Loader, error) {
	switch config.Type {
	case LoaderTypeBigQuery:
		return NewBigQueryLoader(config.ProjectID, config.CredentialsPath, f.logger)

	case LoaderTypePostgres:
		return NewPostgresLoader(
			config.Host,
			config.Port,
			config.User,
			config.Password,
			config.Database,
			f.logger,
		)

	case LoaderTypeDuckDB:
		return NewDuckDBLoader(config.FilePath, f.logger)

	default:
		return nil, fmt.Errorf("unsupported loader type: %s", config.Type)
	}
}

