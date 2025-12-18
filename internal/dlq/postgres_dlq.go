package dlq

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/lib/pq"
)

type PostgresDLQ struct {
	db        *sql.DB
	tableName string
}

type PostgresDLQConfig struct {
	Host      string
	Port      int
	User      string
	Password  string
	Database  string
	Schema    string
	TableName string
}

func NewPostgresDLQ(config PostgresDLQConfig) (*PostgresDLQ, error) {
	dsn := fmt.Sprintf("host=%s port=%d user=%s password=%s dbname=%s sslmode=disable",
		config.Host, config.Port, config.User, config.Password, config.Database,
	)

	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open postgres connection: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	tableName := "dead_letter_queue"
	if config.TableName != "" {
		tableName = config.TableName
	}
	if config.Schema != "" {
		tableName = config.Schema + "." + tableName
	}

	dlq := &PostgresDLQ{
		db:        db,
		tableName: tableName,
	}

	if err := dlq.ensureTable(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to ensure DLQ table: %w", err)
	}

	return dlq, nil
}

func (q *PostgresDLQ) ensureTable(ctx context.Context) error {
	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(100) PRIMARY KEY,
			run_id VARCHAR(100) NOT NULL,
			record_index INTEGER NOT NULL,
			original_data JSONB NOT NULL,
			failure_reason VARCHAR(50) NOT NULL,
			error_message TEXT,
			retry_count INTEGER DEFAULT 0,
			created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			last_retry_at TIMESTAMP,
			metadata JSONB
		)
	`, q.tableName)

	_, err := q.db.ExecContext(ctx, query)
	if err != nil {
		return err
	}

	return nil
}

func (q *PostgresDLQ) Push(ctx context.Context, record *DeadLetterRecord) error {
	if record.ID == "" {
		record.ID = fmt.Sprintf("dlq-%d", time.Now().UnixNano())
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}

	originalDataJSON, _ := json.Marshal(record.OriginalData)
	metadataJSON, _ := json.Marshal(record.Metadata)

	query := fmt.Sprintf(`
		INSERT INTO %s (
			id, run_id, record_index, original_data, failure_reason,
			error_message, retry_count, created_at, last_retry_at, metadata
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
	`, q.tableName)

	_, err := q.db.ExecContext(ctx, query,
		record.ID,
		record.RunID,
		record.RecordIndex,
		originalDataJSON,
		record.FailureReason,
		record.ErrorMessage,
		record.RetryCount,
		record.CreatedAt,
		record.LastRetryAt,
		metadataJSON,
	)

	return err
}

func (q *PostgresDLQ) Pop(ctx context.Context) (*DeadLetterRecord, error) {
	tx, err := q.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	selectQuery := fmt.Sprintf(`
		SELECT id, run_id, record_index, original_data, failure_reason,
			   error_message, retry_count, created_at, last_retry_at, metadata
		FROM %s ORDER BY created_at ASC LIMIT 1 FOR UPDATE SKIP LOCKED
	`, q.tableName)

	record, err := q.scanRecord(tx.QueryRowContext(ctx, selectQuery))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	deleteQuery := fmt.Sprintf("DELETE FROM %s WHERE id = $1", q.tableName)
	_, err = tx.ExecContext(ctx, deleteQuery, record.ID)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}

	return record, nil
}

func (q *PostgresDLQ) Peek(ctx context.Context, limit int) ([]*DeadLetterRecord, error) {
	query := fmt.Sprintf(`
		SELECT id, run_id, record_index, original_data, failure_reason,
			   error_message, retry_count, created_at, last_retry_at, metadata
		FROM %s ORDER BY created_at ASC LIMIT $1
	`, q.tableName)

	rows, err := q.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return q.scanRecords(rows)
}

func (q *PostgresDLQ) GetByRunID(ctx context.Context, runID string) ([]*DeadLetterRecord, error) {
	query := fmt.Sprintf(`
		SELECT id, run_id, record_index, original_data, failure_reason,
			   error_message, retry_count, created_at, last_retry_at, metadata
		FROM %s WHERE run_id = $1 ORDER BY record_index ASC
	`, q.tableName)

	rows, err := q.db.QueryContext(ctx, query, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return q.scanRecords(rows)
}

func (q *PostgresDLQ) MarkRetried(ctx context.Context, id string) error {
	query := fmt.Sprintf(`
		UPDATE %s SET retry_count = retry_count + 1, last_retry_at = CURRENT_TIMESTAMP
		WHERE id = $1
	`, q.tableName)

	result, err := q.db.ExecContext(ctx, query, id)
	if err != nil {
		return err
	}

	affected, _ := result.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("record not found: %s", id)
	}
	return nil
}

func (q *PostgresDLQ) Delete(ctx context.Context, id string) error {
	query := fmt.Sprintf("DELETE FROM %s WHERE id = $1", q.tableName)
	result, err := q.db.ExecContext(ctx, query, id)
	if err != nil {
		return err
	}

	affected, _ := result.RowsAffected()
	if affected == 0 {
		return fmt.Errorf("record not found: %s", id)
	}
	return nil
}

func (q *PostgresDLQ) Count(ctx context.Context) (int, error) {
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", q.tableName)
	var count int
	err := q.db.QueryRowContext(ctx, query).Scan(&count)
	return count, err
}

func (q *PostgresDLQ) CountByReason(ctx context.Context, reason FailureReason) (int, error) {
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE failure_reason = $1", q.tableName)
	var count int
	err := q.db.QueryRowContext(ctx, query, reason).Scan(&count)
	return count, err
}

func (q *PostgresDLQ) scanRecord(row *sql.Row) (*DeadLetterRecord, error) {
	var record DeadLetterRecord
	var originalDataJSON, metadataJSON []byte
	var lastRetryAt sql.NullTime

	err := row.Scan(
		&record.ID,
		&record.RunID,
		&record.RecordIndex,
		&originalDataJSON,
		&record.FailureReason,
		&record.ErrorMessage,
		&record.RetryCount,
		&record.CreatedAt,
		&lastRetryAt,
		&metadataJSON,
	)
	if err != nil {
		return nil, err
	}

	json.Unmarshal(originalDataJSON, &record.OriginalData)
	json.Unmarshal(metadataJSON, &record.Metadata)
	if lastRetryAt.Valid {
		record.LastRetryAt = &lastRetryAt.Time
	}

	return &record, nil
}

func (q *PostgresDLQ) scanRecords(rows *sql.Rows) ([]*DeadLetterRecord, error) {
	var records []*DeadLetterRecord
	for rows.Next() {
		var record DeadLetterRecord
		var originalDataJSON, metadataJSON []byte
		var lastRetryAt sql.NullTime

		err := rows.Scan(
			&record.ID,
			&record.RunID,
			&record.RecordIndex,
			&originalDataJSON,
			&record.FailureReason,
			&record.ErrorMessage,
			&record.RetryCount,
			&record.CreatedAt,
			&lastRetryAt,
			&metadataJSON,
		)
		if err != nil {
			return nil, err
		}

		json.Unmarshal(originalDataJSON, &record.OriginalData)
		json.Unmarshal(metadataJSON, &record.Metadata)
		if lastRetryAt.Valid {
			record.LastRetryAt = &lastRetryAt.Time
		}

		records = append(records, &record)
	}
	return records, nil
}

func (q *PostgresDLQ) Close() error {
	return q.db.Close()
}
