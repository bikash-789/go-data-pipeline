package database

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/lib/pq"

	"modern-data-quality-pipeline/pkg/logger"
)

type PostgresExtractor struct {
	config DatabaseConfig
	logger logger.Logger
}

func NewPostgresExtractor(config DatabaseConfig, log logger.Logger) *PostgresExtractor {
	return &PostgresExtractor{
		config: config,
		logger: log,
	}
}

func (e *PostgresExtractor) SourceType() string {
	return "postgres"
}

func (e *PostgresExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data from PostgreSQL", "database", e.config.Database)

	dsn := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		e.config.Host,
		e.config.Port,
		e.config.User,
		e.config.Password,
		e.config.Database,
	)

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to PostgreSQL: %w", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping PostgreSQL: %w", err)
	}

	rows, err := db.QueryContext(ctx, e.config.Query)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}
	defer rows.Close()

	columns, err := rows.Columns()
	if err != nil {
		return nil, fmt.Errorf("failed to get columns: %w", err)
	}

	result := &RawData{
		Headers: columns,
		Rows:    make([]map[string]interface{}, 0),
	}

	for rows.Next() {
		values := make([]interface{}, len(columns))
		valuePtrs := make([]interface{}, len(columns))
		for i := range values {
			valuePtrs[i] = &values[i]
		}

		if err := rows.Scan(valuePtrs...); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		row := make(map[string]interface{})
		for i, col := range columns {
			val := values[i]
			if b, ok := val.([]byte); ok {
				row[col] = string(b)
			} else {
				row[col] = val
			}
		}
		result.Rows = append(result.Rows, row)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating rows: %w", err)
	}

	e.logger.Info("PostgreSQL extraction completed", "rows", len(result.Rows))

	return result, nil
}
