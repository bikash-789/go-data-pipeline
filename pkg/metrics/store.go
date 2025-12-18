package metrics

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

type MetricsStore interface {
	Save(ctx context.Context, snapshot *MetricsSnapshot, runID string) error
	GetByRunID(ctx context.Context, runID string) ([]*MetricsSnapshot, error)
	GetRecent(ctx context.Context, limit int) ([]*MetricsSnapshot, error)
	GetHistory(ctx context.Context, since time.Time) ([]*MetricsSnapshot, error)
	GetPipelineRuns(ctx context.Context, limit int) ([]*PipelineRunSummary, error)
	Close() error
}

type PipelineRunSummary struct {
	RunID            string    `json:"run_id"`
	StartedAt        time.Time `json:"started_at"`
	CompletedAt      time.Time `json:"completed_at"`
	Duration         int64     `json:"duration_ms"`
	RecordsExtracted int64     `json:"records_extracted"`
	RecordsLoaded    int64     `json:"records_loaded"`
	RecordsFailed    int64     `json:"records_failed"`
	Status           string    `json:"status"`
}

type PostgresMetricsStore struct {
	db *sql.DB
}

func NewPostgresMetricsStore(connStr string) (*PostgresMetricsStore, error) {
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping postgres: %w", err)
	}

	store := &PostgresMetricsStore{db: db}
	if err := store.createTables(); err != nil {
		return nil, fmt.Errorf("failed to create tables: %w", err)
	}

	return store, nil
}

func (s *PostgresMetricsStore) createTables() error {
	query := `
		CREATE SCHEMA IF NOT EXISTS metrics;

		CREATE TABLE IF NOT EXISTS metrics.pipeline_runs (
			id SERIAL PRIMARY KEY,
			run_id VARCHAR(255) UNIQUE NOT NULL,
			started_at TIMESTAMP WITH TIME ZONE NOT NULL,
			completed_at TIMESTAMP WITH TIME ZONE,
			duration_ms BIGINT,
			records_extracted BIGINT DEFAULT 0,
			records_loaded BIGINT DEFAULT 0,
			records_failed BIGINT DEFAULT 0,
			status VARCHAR(50) DEFAULT 'running',
			created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
		);

		CREATE TABLE IF NOT EXISTS metrics.snapshots (
			id SERIAL PRIMARY KEY,
			run_id VARCHAR(255) NOT NULL,
			timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
			data JSONB NOT NULL,
			created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
		);

		CREATE INDEX IF NOT EXISTS idx_snapshots_run_id ON metrics.snapshots(run_id);
		CREATE INDEX IF NOT EXISTS idx_snapshots_timestamp ON metrics.snapshots(timestamp);
		CREATE INDEX IF NOT EXISTS idx_pipeline_runs_started_at ON metrics.pipeline_runs(started_at);
	`

	_, err := s.db.Exec(query)
	return err
}

func (s *PostgresMetricsStore) Save(ctx context.Context, snapshot *MetricsSnapshot, runID string) error {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("failed to marshal snapshot: %w", err)
	}

	query := `
		INSERT INTO metrics.snapshots (run_id, timestamp, data)
		VALUES ($1, $2, $3)
	`

	_, err = s.db.ExecContext(ctx, query, runID, snapshot.Timestamp, data)
	if err != nil {
		return fmt.Errorf("failed to save snapshot: %w", err)
	}

	updateQuery := `
		UPDATE metrics.pipeline_runs
		SET records_extracted = $2,
			records_loaded = $3,
			records_failed = $4
		WHERE run_id = $1
	`
	_, _ = s.db.ExecContext(ctx, updateQuery, runID,
		snapshot.RecordsExtracted,
		snapshot.RecordsLoaded,
		snapshot.RecordsFailed,
	)

	return nil
}

func (s *PostgresMetricsStore) StartRun(ctx context.Context, runID string) error {
	query := `
		INSERT INTO metrics.pipeline_runs (run_id, started_at, status)
		VALUES ($1, $2, 'running')
		ON CONFLICT (run_id) DO UPDATE SET started_at = $2, status = 'running'
	`
	_, err := s.db.ExecContext(ctx, query, runID, time.Now().UTC())
	return err
}

func (s *PostgresMetricsStore) CompleteRun(ctx context.Context, runID string, durationMs int64, status string) error {
	query := `
		UPDATE metrics.pipeline_runs
		SET completed_at = $2, duration_ms = $3, status = $4
		WHERE run_id = $1
	`
	_, err := s.db.ExecContext(ctx, query, runID, time.Now().UTC(), durationMs, status)
	return err
}

func (s *PostgresMetricsStore) GetByRunID(ctx context.Context, runID string) ([]*MetricsSnapshot, error) {
	query := `
		SELECT data FROM metrics.snapshots
		WHERE run_id = $1
		ORDER BY timestamp ASC
	`

	rows, err := s.db.QueryContext(ctx, query, runID)
	if err != nil {
		return nil, fmt.Errorf("failed to query snapshots: %w", err)
	}
	defer rows.Close()

	var snapshots []*MetricsSnapshot
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		var snapshot MetricsSnapshot
		if err := json.Unmarshal(data, &snapshot); err != nil {
			return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
		}
		snapshots = append(snapshots, &snapshot)
	}

	return snapshots, nil
}

func (s *PostgresMetricsStore) GetRecent(ctx context.Context, limit int) ([]*MetricsSnapshot, error) {
	query := `
		SELECT data FROM metrics.snapshots
		ORDER BY timestamp DESC
		LIMIT $1
	`

	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query snapshots: %w", err)
	}
	defer rows.Close()

	var snapshots []*MetricsSnapshot
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		var snapshot MetricsSnapshot
		if err := json.Unmarshal(data, &snapshot); err != nil {
			return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
		}
		snapshots = append(snapshots, &snapshot)
	}

	for i, j := 0, len(snapshots)-1; i < j; i, j = i+1, j-1 {
		snapshots[i], snapshots[j] = snapshots[j], snapshots[i]
	}

	return snapshots, nil
}

func (s *PostgresMetricsStore) GetHistory(ctx context.Context, since time.Time) ([]*MetricsSnapshot, error) {
	query := `
		SELECT data FROM metrics.snapshots
		WHERE timestamp >= $1
		ORDER BY timestamp ASC
	`

	rows, err := s.db.QueryContext(ctx, query, since)
	if err != nil {
		return nil, fmt.Errorf("failed to query snapshots: %w", err)
	}
	defer rows.Close()

	var snapshots []*MetricsSnapshot
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}

		var snapshot MetricsSnapshot
		if err := json.Unmarshal(data, &snapshot); err != nil {
			return nil, fmt.Errorf("failed to unmarshal snapshot: %w", err)
		}
		snapshots = append(snapshots, &snapshot)
	}

	return snapshots, nil
}

func (s *PostgresMetricsStore) GetPipelineRuns(ctx context.Context, limit int) ([]*PipelineRunSummary, error) {
	query := `
		SELECT run_id, started_at, COALESCE(completed_at, NOW()), 
			   COALESCE(duration_ms, 0), records_extracted, records_loaded, 
			   records_failed, status
		FROM metrics.pipeline_runs
		ORDER BY started_at DESC
		LIMIT $1
	`

	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to query pipeline runs: %w", err)
	}
	defer rows.Close()

	var runs []*PipelineRunSummary
	for rows.Next() {
		var run PipelineRunSummary
		if err := rows.Scan(
			&run.RunID, &run.StartedAt, &run.CompletedAt,
			&run.Duration, &run.RecordsExtracted, &run.RecordsLoaded,
			&run.RecordsFailed, &run.Status,
		); err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		runs = append(runs, &run)
	}

	return runs, nil
}

func (s *PostgresMetricsStore) Close() error {
	return s.db.Close()
}

type MetricsRecorder struct {
	store    MetricsStore
	metrics  *PipelineMetrics
	runID    string
	interval time.Duration
	stopCh   chan struct{}
}

func NewMetricsRecorder(store MetricsStore, metrics *PipelineMetrics, runID string, interval time.Duration) *MetricsRecorder {
	return &MetricsRecorder{
		store:    store,
		metrics:  metrics,
		runID:    runID,
		interval: interval,
		stopCh:   make(chan struct{}),
	}
}

func (r *MetricsRecorder) Start(ctx context.Context) error {
	if pgStore, ok := r.store.(*PostgresMetricsStore); ok {
		if err := pgStore.StartRun(ctx, r.runID); err != nil {
			return err
		}
	}

	go func() {
		ticker := time.NewTicker(r.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-r.stopCh:
				return
			case <-ticker.C:
				snapshot := r.metrics.Snapshot()
				_ = r.store.Save(ctx, snapshot, r.runID)
			}
		}
	}()

	return nil
}

func (r *MetricsRecorder) Stop(ctx context.Context, durationMs int64, status string) error {
	close(r.stopCh)

	snapshot := r.metrics.Snapshot()
	if err := r.store.Save(ctx, snapshot, r.runID); err != nil {
		return err
	}

	if pgStore, ok := r.store.(*PostgresMetricsStore); ok {
		return pgStore.CompleteRun(ctx, r.runID, durationMs, status)
	}

	return nil
}
