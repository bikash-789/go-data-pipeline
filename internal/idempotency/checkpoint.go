package idempotency

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type CheckpointState string

const (
	StateStarted      CheckpointState = "STARTED"
	StateExtracting   CheckpointState = "EXTRACTING"
	StateTransforming CheckpointState = "TRANSFORMING"
	StateValidating   CheckpointState = "VALIDATING"
	StateLoading      CheckpointState = "LOADING"
	StateCompleted    CheckpointState = "COMPLETED"
	StateFailed       CheckpointState = "FAILED"
)

func (s CheckpointState) String() string {
	return string(s)
}

func (s CheckpointState) IsValid() bool {
	switch s {
	case StateStarted, StateExtracting, StateTransforming,
		StateValidating, StateLoading, StateCompleted, StateFailed:
		return true
	}
	return false
}

func (s CheckpointState) IsTerminal() bool {
	return s == StateCompleted || s == StateFailed
}

type Checkpoint struct {
	RunID            string          `json:"run_id"`
	IdempotencyKey   IdempotencyKey  `json:"idempotency_key"`
	State            CheckpointState `json:"state"`
	ProcessedRecords int             `json:"processed_records"`
	TotalRecords     int             `json:"total_records"`
	LastProcessedAt  time.Time       `json:"last_processed_at"`
	StartedAt        time.Time       `json:"started_at"`
	CompletedAt      *time.Time      `json:"completed_at,omitempty"`
	ErrorMessage     string          `json:"error_message,omitempty"`
	Metadata         map[string]any  `json:"metadata,omitempty"`
}

type CheckpointStore interface {
	Save(ctx context.Context, checkpoint *Checkpoint) error
	Load(ctx context.Context, runID string) (*Checkpoint, error)
	Exists(ctx context.Context, idempotencyKey IdempotencyKey) (bool, error)
	MarkCompleted(ctx context.Context, runID string) error
	MarkFailed(ctx context.Context, runID string, err error) error
}

type FileCheckpointStore struct {
	baseDir string
	mu      sync.RWMutex
}

func NewFileCheckpointStore(baseDir string) (*FileCheckpointStore, error) {
	if err := os.MkdirAll(baseDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create checkpoint directory: %w", err)
	}
	return &FileCheckpointStore{baseDir: baseDir}, nil
}

func (s *FileCheckpointStore) filePath(runID string) string {
	return filepath.Join(s.baseDir, fmt.Sprintf("%s.json", runID))
}

func (s *FileCheckpointStore) Save(ctx context.Context, checkpoint *Checkpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	checkpoint.LastProcessedAt = time.Now().UTC()
	data, err := json.MarshalIndent(checkpoint, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal checkpoint: %w", err)
	}

	if err := os.WriteFile(s.filePath(checkpoint.RunID), data, 0644); err != nil {
		return fmt.Errorf("failed to write checkpoint file: %w", err)
	}

	return nil
}

func (s *FileCheckpointStore) Load(ctx context.Context, runID string) (*Checkpoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	data, err := os.ReadFile(s.filePath(runID))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read checkpoint file: %w", err)
	}

	var checkpoint Checkpoint
	if err := json.Unmarshal(data, &checkpoint); err != nil {
		return nil, fmt.Errorf("failed to unmarshal checkpoint: %w", err)
	}

	return &checkpoint, nil
}

func (s *FileCheckpointStore) Exists(ctx context.Context, idempotencyKey IdempotencyKey) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entries, err := os.ReadDir(s.baseDir)
	if err != nil {
		return false, fmt.Errorf("failed to read checkpoint directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		data, err := os.ReadFile(filepath.Join(s.baseDir, entry.Name()))
		if err != nil {
			continue
		}

		var checkpoint Checkpoint
		if err := json.Unmarshal(data, &checkpoint); err != nil {
			continue
		}

		if checkpoint.IdempotencyKey == idempotencyKey && checkpoint.State == StateCompleted {
			return true, nil
		}
	}

	return false, nil
}

func (s *FileCheckpointStore) MarkCompleted(ctx context.Context, runID string) error {
	checkpoint, err := s.Load(ctx, runID)
	if err != nil {
		return err
	}
	if checkpoint == nil {
		return fmt.Errorf("checkpoint not found for run: %s", runID)
	}

	checkpoint.State = StateCompleted
	now := time.Now().UTC()
	checkpoint.CompletedAt = &now

	return s.Save(ctx, checkpoint)
}

func (s *FileCheckpointStore) MarkFailed(ctx context.Context, runID string, pipelineErr error) error {
	checkpoint, err := s.Load(ctx, runID)
	if err != nil {
		return err
	}
	if checkpoint == nil {
		return fmt.Errorf("checkpoint not found for run: %s", runID)
	}

	checkpoint.State = StateFailed
	checkpoint.ErrorMessage = pipelineErr.Error()

	return s.Save(ctx, checkpoint)
}
