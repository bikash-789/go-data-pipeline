package loader

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/marcboeker/go-duckdb"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/pkg/logger"
)

type DuckDBLoader struct {
	db       *sql.DB
	filePath string
	logger   logger.Logger
}

func NewDuckDBLoader(filePath string, log logger.Logger) (*DuckDBLoader, error) {
	dsn := filePath
	if dsn == "" {
		dsn = ":memory:"
	}

	db, err := sql.Open("duckdb", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open duckdb connection: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping duckdb: %w", err)
	}

	return &DuckDBLoader{
		db:       db,
		filePath: filePath,
		logger:   log,
	}, nil
}

func (l *DuckDBLoader) LoaderType() LoaderType {
	return LoaderTypeDuckDB
}

func (l *DuckDBLoader) Close() error {
	return l.db.Close()
}

func (l *DuckDBLoader) Load(ctx context.Context, records []domain.Record, config LoadConfig) (*LoadResult, error) {
	startTime := time.Now()
	l.logger.Info("loading records to DuckDB",
		"table", config.DestinationTable,
		"schema", config.Schema,
		"recordCount", len(records),
	)

	if len(records) == 0 {
		return &LoadResult{
			RowsLoaded:  0,
			Destination: config.DestinationTable,
			Duration:    time.Since(startTime).Milliseconds(),
		}, nil
	}

	tableName := config.DestinationTable
	if config.Schema != "" {
		if _, err := l.db.ExecContext(ctx, fmt.Sprintf("CREATE SCHEMA IF NOT EXISTS %s", config.Schema)); err != nil {
			return nil, fmt.Errorf("failed to create schema: %w", err)
		}
		tableName = config.Schema + "." + config.DestinationTable
	}

	createTableSQL := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			invoice_no VARCHAR,
			stock_code VARCHAR,
			description VARCHAR,
			quantity INTEGER,
			invoice_date TIMESTAMP,
			unit_price DOUBLE,
			customer_id VARCHAR,
			country VARCHAR,
			ingestion_timestamp TIMESTAMP,
			PRIMARY KEY (invoice_no, stock_code, invoice_date)
		)
	`, tableName)

	if _, err := l.db.ExecContext(ctx, createTableSQL); err != nil {
		return nil, fmt.Errorf("failed to create table: %w", err)
	}

	if config.WriteDisposition == WriteDispositionTruncate {
		if _, err := l.db.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", tableName)); err != nil {
			return nil, fmt.Errorf("failed to truncate table: %w", err)
		}
	}

	batchSize := config.BatchSize
	if batchSize == 0 {
		batchSize = constants.DefaultBatchSize
	}

	rowsLoaded := 0

	for i := 0; i < len(records); i += batchSize {
		end := i + batchSize
		if end > len(records) {
			end = len(records)
		}

		batch := records[i:end]
		count, err := l.insertBatch(ctx, tableName, batch)
		if err != nil {
			return nil, fmt.Errorf("failed to insert batch: %w", err)
		}
		rowsLoaded += count
	}

	result := &LoadResult{
		RowsLoaded:  rowsLoaded,
		Destination: tableName,
		Duration:    time.Since(startTime).Milliseconds(),
	}

	l.logger.Info("DuckDB load completed",
		"rowsLoaded", result.RowsLoaded,
		"duration", result.Duration,
	)

	return result, nil
}

func (l *DuckDBLoader) insertBatch(ctx context.Context, tableName string, records []domain.Record) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareContext(ctx, fmt.Sprintf(`
		INSERT OR REPLACE INTO %s 
		(invoice_no, stock_code, description, quantity, invoice_date, unit_price, customer_id, country, ingestion_timestamp)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
	`, tableName))
	if err != nil {
		return 0, fmt.Errorf("failed to prepare statement: %w", err)
	}
	defer stmt.Close()

	inserted := 0
	for _, record := range records {
		order, ok := record.(*entity.Order)
		if !ok {
			continue
		}

		_, err := stmt.ExecContext(ctx,
			order.InvoiceNo,
			order.StockCode,
			order.Description,
			order.Quantity,
			order.InvoiceDate,
			order.UnitPrice,
			order.CustomerID,
			order.Country,
			order.IngestionTimestamp,
		)
		if err != nil {
			l.logger.Warn("failed to insert record", "error", err.Error())
			continue
		}
		inserted++
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("failed to commit transaction: %w", err)
	}

	return inserted, nil
}
