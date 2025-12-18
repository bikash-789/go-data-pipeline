package idempotency

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "github.com/lib/pq"
)

type PostgresCheckpointStore struct {
	db        *sql.DB
	tableName string
}

type PostgresStoreConfig struct {
	Host      string
	Port      int
	User      string
	Password  string
	Database  string
	Schema    string
	TableName string
}

func NewPostgresCheckpointStore(config PostgresStoreConfig) (*PostgresCheckpointStore, error) {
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

	tableName := "pipeline_checkpoints"
	if config.TableName != "" {
		tableName = config.TableName
	}
	if config.Schema != "" {
		tableName = config.Schema + "." + tableName
	}

	store := &PostgresCheckpointStore{
		db:        db,
		tableName: tableName,
	}

	if err := store.ensureTable(context.Background()); err != nil {
		return nil, fmt.Errorf("failed to ensure checkpoint table: %w", err)
	}

	return store, nil
}

func (s *PostgresCheckpointStore) ensureTable(ctx context.Context) error {
	query := fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s (
			run_id VARCHAR(100) PRIMARY KEY,
			idempotency_key VARCHAR(64) NOT NULL,
			state VARCHAR(20) NOT NULL,
			processed_records INTEGER DEFAULT 0,
			total_records INTEGER DEFAULT 0,
			last_processed_at TIMESTAMP,
			started_at TIMESTAMP NOT NULL,
			completed_at TIMESTAMP,
			error_message TEXT,
			metadata JSONB,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
			updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		)
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query)
	if err != nil {
		return err
	}

	return nil
}

func (s *PostgresCheckpointStore) Save(ctx context.Context, checkpoint *Checkpoint) error {
	checkpoint.LastProcessedAt = time.Now().UTC()

	metadataJSON, err := json.Marshal(checkpoint.Metadata)
	if err != nil {
		metadataJSON = []byte("{}")
	}

	query := fmt.Sprintf(`
		INSERT INTO %s (
			run_id, idempotency_key, state, processed_records, total_records,
			last_processed_at, started_at, completed_at, error_message, metadata, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, CURRENT_TIMESTAMP)
		ON CONFLICT (run_id) DO UPDATE SET
			state = EXCLUDED.state,
			processed_records = EXCLUDED.processed_records,
			total_records = EXCLUDED.total_records,
			last_processed_at = EXCLUDED.last_processed_at,
			completed_at = EXCLUDED.completed_at,
			error_message = EXCLUDED.error_message,
			metadata = EXCLUDED.metadata,
			updated_at = CURRENT_TIMESTAMP
	`, s.tableName)

	_, err = s.db.ExecContext(ctx, query,
		checkpoint.RunID,
		checkpoint.IdempotencyKey,
		checkpoint.State,
		checkpoint.ProcessedRecords,
		checkpoint.TotalRecords,
		checkpoint.LastProcessedAt,
		checkpoint.StartedAt,
		checkpoint.CompletedAt,
		checkpoint.ErrorMessage,
		metadataJSON,
	)

	return err
}

func (s *PostgresCheckpointStore) Load(ctx context.Context, runID string) (*Checkpoint, error) {
	query := fmt.Sprintf(`
		SELECT run_id, idempotency_key, state, processed_records, total_records,
			   last_processed_at, started_at, completed_at, error_message, metadata
		FROM %s WHERE run_id = $1
	`, s.tableName)

	var checkpoint Checkpoint
	var metadataJSON []byte
	var completedAt sql.NullTime
	var lastProcessedAt sql.NullTime

	err := s.db.QueryRowContext(ctx, query, runID).Scan(
		&checkpoint.RunID,
		&checkpoint.IdempotencyKey,
		&checkpoint.State,
		&checkpoint.ProcessedRecords,
		&checkpoint.TotalRecords,
		&lastProcessedAt,
		&checkpoint.StartedAt,
		&completedAt,
		&checkpoint.ErrorMessage,
		&metadataJSON,
	)

	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load checkpoint: %w", err)
	}

	if completedAt.Valid {
		checkpoint.CompletedAt = &completedAt.Time
	}
	if lastProcessedAt.Valid {
		checkpoint.LastProcessedAt = lastProcessedAt.Time
	}

	if len(metadataJSON) > 0 {
		json.Unmarshal(metadataJSON, &checkpoint.Metadata)
	}

	return &checkpoint, nil
}

func (s *PostgresCheckpointStore) Exists(ctx context.Context, idempotencyKey IdempotencyKey) (bool, error) {
	query := fmt.Sprintf(`
		SELECT EXISTS(
			SELECT 1 FROM %s 
			WHERE idempotency_key = $1 AND state = $2
		)
	`, s.tableName)

	var exists bool
	err := s.db.QueryRowContext(ctx, query, idempotencyKey, StateCompleted).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("failed to check idempotency key: %w", err)
	}

	return exists, nil
}

func (s *PostgresCheckpointStore) MarkCompleted(ctx context.Context, runID string) error {
	query := fmt.Sprintf(`
		UPDATE %s SET state = $1, completed_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
		WHERE run_id = $2
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query, StateCompleted, runID)
	return err
}

func (s *PostgresCheckpointStore) MarkFailed(ctx context.Context, runID string, pipelineErr error) error {
	query := fmt.Sprintf(`
		UPDATE %s SET state = $1, error_message = $2, updated_at = CURRENT_TIMESTAMP
		WHERE run_id = $3
	`, s.tableName)

	_, err := s.db.ExecContext(ctx, query, StateFailed, pipelineErr.Error(), runID)
	return err
}

func (s *PostgresCheckpointStore) Close() error {
	return s.db.Close()
}

func (s *PostgresCheckpointStore) GetRecentCheckpoints(ctx context.Context, limit int) ([]*Checkpoint, error) {
	query := fmt.Sprintf(`
		SELECT run_id, idempotency_key, state, processed_records, total_records,
			   last_processed_at, started_at, completed_at, error_message, metadata
		FROM %s 
		ORDER BY started_at DESC
		LIMIT $1
	`, s.tableName)

	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query checkpoints: %w", err)
	}
	defer rows.Close()

	var checkpoints []*Checkpoint
	for rows.Next() {
		var checkpoint Checkpoint
		var metadataJSON []byte
		var completedAt sql.NullTime
		var lastProcessedAt sql.NullTime

		err := rows.Scan(
			&checkpoint.RunID,
			&checkpoint.IdempotencyKey,
			&checkpoint.State,
			&checkpoint.ProcessedRecords,
			&checkpoint.TotalRecords,
			&lastProcessedAt,
			&checkpoint.StartedAt,
			&completedAt,
			&checkpoint.ErrorMessage,
			&metadataJSON,
		)
		if err != nil {
			return nil, fmt.Errorf("failed to scan checkpoint: %w", err)
		}

		if completedAt.Valid {
			checkpoint.CompletedAt = &completedAt.Time
		}
		if lastProcessedAt.Valid {
			checkpoint.LastProcessedAt = lastProcessedAt.Time
		}
		if len(metadataJSON) > 0 {
			_ = json.Unmarshal(metadataJSON, &checkpoint.Metadata)
		}

		checkpoints = append(checkpoints, &checkpoint)
	}

	return checkpoints, nil
}
