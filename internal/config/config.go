package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"modern-data-quality-pipeline/internal/extractor"
	"modern-data-quality-pipeline/internal/loader"
)

type TemporalConfig struct {
	HostPort  string `yaml:"host_port"`
	Namespace string `yaml:"namespace"`
	TaskQueue string `yaml:"task_queue"`
}

type SourceConfig struct {
	Type     extractor.SourceType  `yaml:"type"`
	File     *FileSourceConfig     `yaml:"file,omitempty"`
	Database *DatabaseSourceConfig `yaml:"database,omitempty"`
	API      *APISourceConfig      `yaml:"api,omitempty"`
	Web      *WebSourceConfig      `yaml:"web,omitempty"`
}

type FileSourceConfig struct {
	Path   string `yaml:"path"`
	Format string `yaml:"format"`
}

type DatabaseSourceConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Database string `yaml:"database"`
	Query    string `yaml:"query"`
}

type APISourceConfig struct {
	BaseURL     string               `yaml:"base_url"`
	Endpoint    string               `yaml:"endpoint"`
	Method      extractor.HTTPMethod `yaml:"method"`
	Headers     map[string]string    `yaml:"headers,omitempty"`
	QueryParams map[string]string    `yaml:"query_params,omitempty"`
	AuthType    extractor.AuthType   `yaml:"auth_type,omitempty"`
	AuthToken   string               `yaml:"auth_token,omitempty"`
}

type WebSourceConfig struct {
	URL       string            `yaml:"url"`
	Selectors map[string]string `yaml:"selectors"`
	Timeout   int               `yaml:"timeout"`
}

type DestinationConfig struct {
	Type       loader.LoaderType `yaml:"type"`
	BigQuery   *BigQueryConfig   `yaml:"bigquery,omitempty"`
	PostgreSQL *PostgreSQLConfig `yaml:"postgresql,omitempty"`
	DuckDB     *DuckDBConfig     `yaml:"duckdb,omitempty"`
	Schema     string            `yaml:"schema"`
	Table      string            `yaml:"table"`
	BatchSize  int               `yaml:"batch_size"`
}

type BigQueryConfig struct {
	ProjectID       string `yaml:"project_id"`
	CredentialsPath string `yaml:"credentials_path"`
}

type PostgreSQLConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	Database string `yaml:"database"`
	Schema   string `yaml:"schema"`
	Table    string `yaml:"table"`
}

type DuckDBConfig struct {
	FilePath string `yaml:"file_path"`
}

type CheckpointConfig struct {
	Enabled    bool              `yaml:"enabled"`
	Type       string            `yaml:"type"`
	PostgreSQL *PostgreSQLConfig `yaml:"postgresql,omitempty"`
}

type DLQConfig struct {
	Enabled    bool              `yaml:"enabled"`
	Type       string            `yaml:"type"`
	PostgreSQL *PostgreSQLConfig `yaml:"postgresql,omitempty"`
}

type MetricsConfig struct {
	Enabled  bool   `yaml:"enabled"`
	Exporter string `yaml:"exporter"`
}

type PipelineConfig struct {
	Name            string        `yaml:"name"`
	DataLoadTimeout time.Duration `yaml:"data_load_timeout"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type Config struct {
	Temporal    TemporalConfig    `yaml:"temporal"`
	Source      SourceConfig      `yaml:"source"`
	Destination DestinationConfig `yaml:"destination"`
	Checkpoint  *CheckpointConfig `yaml:"checkpoint,omitempty"`
	DLQ         *DLQConfig        `yaml:"dlq,omitempty"`
	Metrics     *MetricsConfig    `yaml:"metrics,omitempty"`
	Pipeline    PipelineConfig    `yaml:"pipeline"`
	Logging     LoggingConfig     `yaml:"logging"`
}

func Load(configPath string) (*Config, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", configPath, err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config YAML: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("configuration validation failed: %w", err)
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Temporal.HostPort == "" {
		return fmt.Errorf("temporal.host_port is required")
	}
	if c.Temporal.Namespace == "" {
		return fmt.Errorf("temporal.namespace is required")
	}
	if c.Temporal.TaskQueue == "" {
		return fmt.Errorf("temporal.task_queue is required")
	}
	if c.Source.Type == "" {
		return fmt.Errorf("source.type is required")
	}
	if c.Destination.Type == "" {
		return fmt.Errorf("destination.type is required")
	}

	return nil
}

func (c *Config) ToExtractorConfig() extractor.ExtractorConfig {
	config := extractor.ExtractorConfig{
		SourceType: c.Source.Type,
	}

	switch c.Source.Type {
	case extractor.SourceTypeCSV, extractor.SourceTypeJSON:
		if c.Source.File != nil {
			config.FilePath = c.Source.File.Path
		}
	case extractor.SourceTypeMySQL, extractor.SourceTypePostgres:
		if c.Source.Database != nil {
			config.DBConfig = &extractor.DatabaseConfig{
				Host:     c.Source.Database.Host,
				Port:     c.Source.Database.Port,
				User:     c.Source.Database.User,
				Password: c.Source.Database.Password,
				Database: c.Source.Database.Database,
				Query:    c.Source.Database.Query,
			}
		}
	case extractor.SourceTypeAPI:
		if c.Source.API != nil {
			config.APIConfig = &extractor.APIConfig{
				BaseURL:     c.Source.API.BaseURL,
				Endpoint:    c.Source.API.Endpoint,
				Method:      c.Source.API.Method,
				Headers:     c.Source.API.Headers,
				QueryParams: c.Source.API.QueryParams,
				AuthType:    c.Source.API.AuthType,
				AuthToken:   c.Source.API.AuthToken,
			}
		}
	case extractor.SourceTypeWebScrape:
		if c.Source.Web != nil {
			config.WebConfig = &extractor.WebScraperConfig{
				URL:       c.Source.Web.URL,
				Selectors: c.Source.Web.Selectors,
				Timeout:   c.Source.Web.Timeout,
			}
		}
	}

	return config
}

func (c *Config) ToLoaderConfig() loader.LoaderConfig {
	config := loader.LoaderConfig{
		Type: c.Destination.Type,
	}

	switch c.Destination.Type {
	case loader.LoaderTypeBigQuery:
		if c.Destination.BigQuery != nil {
			config.ProjectID = c.Destination.BigQuery.ProjectID
			config.CredentialsPath = c.Destination.BigQuery.CredentialsPath
		}
	case loader.LoaderTypePostgres:
		if c.Destination.PostgreSQL != nil {
			config.Host = c.Destination.PostgreSQL.Host
			config.Port = c.Destination.PostgreSQL.Port
			config.User = c.Destination.PostgreSQL.User
			config.Password = c.Destination.PostgreSQL.Password
			config.Database = c.Destination.PostgreSQL.Database
		}
	case loader.LoaderTypeDuckDB:
		if c.Destination.DuckDB != nil {
			config.FilePath = c.Destination.DuckDB.FilePath
		}
	}

	return config
}

func (c *Config) ToLoadConfig() loader.LoadConfig {
	return loader.LoadConfig{
		DestinationTable: c.Destination.Table,
		Schema:           c.Destination.Schema,
		WriteDisposition: loader.WriteDispositionAppend,
		BatchSize:        c.Destination.BatchSize,
	}
}
