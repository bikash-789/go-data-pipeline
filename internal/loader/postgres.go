package loader

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	_ "github.com/lib/pq"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/pkg/logger"
)

type PostgresLoader struct {
	db     *sql.DB
	logger logger.Logger
}

func NewPostgresLoader(host string, port int, user, password, database string, log logger.Logger) (*PostgresLoader, error) {
	dsn := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		host, port, user, password, database,
	)

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open postgres connection: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	return &PostgresLoader{
		db:     db,
		logger: log,
	}, nil
}

func (l *PostgresLoader) LoaderType() LoaderType {
	return LoaderTypePostgres
}

func (l *PostgresLoader) Close() error {
	return l.db.Close()
}

func (l *PostgresLoader) Load(ctx context.Context, records []domain.Record, config LoadConfig) (*LoadResult, error) {
	startTime := time.Now()
	l.logger.Info("loading records to PostgreSQL",
		"table", config.DestinationTable,
		"schema", config.Schema,
		"recordCount", len(records),
	)

	if len(records) == 0 {
		return &LoadResult{
			RowsLoaded:  0,
			Destination: fmt.Sprintf("%s.%s", config.Schema, config.DestinationTable),
			Duration:    time.Since(startTime).Milliseconds(),
		}, nil
	}

	tableName := config.DestinationTable
	if config.Schema != "" {
		tableName = config.Schema + "." + config.DestinationTable
	}

	if config.WriteDisposition == WriteDispositionTruncate {
		if _, err := l.db.ExecContext(ctx, fmt.Sprintf("TRUNCATE TABLE %s", tableName)); err != nil {
			return nil, fmt.Errorf("failed to truncate table: %w", err)
		}
	}

	tx, err := l.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to begin transaction: %w", err)
	}
	defer tx.Rollback()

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
		count, err := l.upsertBatch(ctx, tx, tableName, batch)
		if err != nil {
			return nil, fmt.Errorf("failed to upsert batch: %w", err)
		}
		rowsLoaded += count
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("failed to commit transaction: %w", err)
	}

	result := &LoadResult{
		RowsLoaded:  rowsLoaded,
		Destination: tableName,
		Duration:    time.Since(startTime).Milliseconds(),
	}

	l.logger.Info("PostgreSQL load completed",
		"rowsLoaded", result.RowsLoaded,
		"duration", result.Duration,
	)

	return result, nil
}

func sanitizeUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	v := make([]rune, 0, len(s))
	for i, r := range s {
		if r == utf8.RuneError {
			_, size := utf8.DecodeRuneInString(s[i:])
			if size == 1 {
				continue
			}
		}
		v = append(v, r)
	}
	return string(v)
}

func (l *PostgresLoader) upsertBatch(ctx context.Context, tx *sql.Tx, tableName string, records []domain.Record) (int, error) {
	if len(records) == 0 {
		return 0, nil
	}

	columns := []string{
		"invoice_no", "stock_code", "description", "quantity",
		"invoice_date", "unit_price", "customer_id", "country", "ingestion_timestamp",
	}

	conflictColumns := []string{"invoice_no", "stock_code", "invoice_date"}

	updateColumns := []string{
		"description", "quantity", "unit_price", "customer_id", "country", "ingestion_timestamp",
	}

	valueStrings := make([]string, 0, len(records))
	valueArgs := make([]interface{}, 0, len(records)*len(columns))
	argIndex := 1

	for _, record := range records {
		order, ok := record.(*entity.Order)
		if !ok {
			continue
		}

		placeholders := make([]string, len(columns))
		for i := range columns {
			placeholders[i] = fmt.Sprintf("$%d", argIndex)
			argIndex++
		}
		valueStrings = append(valueStrings, "("+strings.Join(placeholders, ", ")+")")

		valueArgs = append(valueArgs,
			sanitizeUTF8(order.InvoiceNo),
			sanitizeUTF8(order.StockCode),
			sanitizeUTF8(order.Description),
			order.Quantity,
			order.InvoiceDate,
			order.UnitPrice,
			sanitizeUTF8(order.CustomerID),
			sanitizeUTF8(order.Country),
			order.IngestionTimestamp,
		)
	}

	updateSet := make([]string, len(updateColumns))
	for i, col := range updateColumns {
		updateSet[i] = fmt.Sprintf("%s = EXCLUDED.%s", col, col)
	}

	query := fmt.Sprintf(
		`INSERT INTO %s (%s) VALUES %s
		ON CONFLICT (%s) DO UPDATE SET %s`,
		tableName,
		strings.Join(columns, ", "),
		strings.Join(valueStrings, ", "),
		strings.Join(conflictColumns, ", "),
		strings.Join(updateSet, ", "),
	)

	result, err := tx.ExecContext(ctx, query, valueArgs...)
	if err != nil {
		return 0, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return len(valueStrings), nil
	}

	return int(affected), nil
}
