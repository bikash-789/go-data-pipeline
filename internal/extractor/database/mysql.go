package database

import (
	"context"
	"database/sql"
	"fmt"

	_ "github.com/go-sql-driver/mysql"

	"modern-data-quality-pipeline/pkg/logger"
)

type DatabaseConfig struct {
	Host     string
	Port     int
	User     string
	Password string
	Database string
	Query    string
}

type RawData struct {
	Headers []string
	Rows    []map[string]interface{}
}

type MySQLExtractor struct {
	config DatabaseConfig
	logger logger.Logger
}

func NewMySQLExtractor(config DatabaseConfig, log logger.Logger) *MySQLExtractor {
	return &MySQLExtractor{
		config: config,
		logger: log,
	}
}

func (e *MySQLExtractor) SourceType() string {
	return "mysql"
}

func (e *MySQLExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data from MySQL", "database", e.config.Database)

	dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?parseTime=true",
		e.config.User,
		e.config.Password,
		e.config.Host,
		e.config.Port,
		e.config.Database,
	)

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to MySQL: %w", err)
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("failed to ping MySQL: %w", err)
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

	e.logger.Info("MySQL extraction completed", "rows", len(result.Rows))

	return result, nil
}
