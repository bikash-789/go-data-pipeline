package dlq

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type FailureReason string

const (
	ReasonExtractionFailed   FailureReason = "EXTRACTION_FAILED"
	ReasonTransformFailed    FailureReason = "TRANSFORM_FAILED"
	ReasonValidationFailed   FailureReason = "VALIDATION_FAILED"
	ReasonLoadFailed         FailureReason = "LOAD_FAILED"
	ReasonMaxRetriesExceeded FailureReason = "MAX_RETRIES_EXCEEDED"
	ReasonUnknown            FailureReason = "UNKNOWN"
)

func (f FailureReason) String() string {
	return string(f)
}

func (f FailureReason) IsValid() bool {
	switch f {
	case ReasonExtractionFailed, ReasonTransformFailed, ReasonValidationFailed,
		ReasonLoadFailed, ReasonMaxRetriesExceeded, ReasonUnknown:
		return true
	}
	return false
}

func (f FailureReason) IsRetryable() bool {
	switch f {
	case ReasonExtractionFailed, ReasonLoadFailed:
		return true
	}
	return false
}

type DeadLetterRecord struct {
	ID            string                 `json:"id"`
	RunID         string                 `json:"run_id"`
	RecordIndex   int                    `json:"record_index"`
	OriginalData  map[string]interface{} `json:"original_data"`
	FailureReason FailureReason          `json:"failure_reason"`
	ErrorMessage  string                 `json:"error_message"`
	RetryCount    int                    `json:"retry_count"`
	CreatedAt     time.Time              `json:"created_at"`
	LastRetryAt   *time.Time             `json:"last_retry_at,omitempty"`
	Metadata      map[string]interface{} `json:"metadata,omitempty"`
}

type DeadLetterQueue interface {
	Push(ctx context.Context, record *DeadLetterRecord) error
	Pop(ctx context.Context) (*DeadLetterRecord, error)
	Peek(ctx context.Context, limit int) ([]*DeadLetterRecord, error)
	GetByRunID(ctx context.Context, runID string) ([]*DeadLetterRecord, error)
	MarkRetried(ctx context.Context, id string) error
	Delete(ctx context.Context, id string) error
	Count(ctx context.Context) (int, error)
	CountByReason(ctx context.Context, reason FailureReason) (int, error)
}

type InMemoryDLQ struct {
	records []*DeadLetterRecord
	mu      sync.RWMutex
}

func NewInMemoryDLQ() *InMemoryDLQ {
	return &InMemoryDLQ{
		records: make([]*DeadLetterRecord, 0),
	}
}

func (q *InMemoryDLQ) Push(ctx context.Context, record *DeadLetterRecord) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if record.ID == "" {
		record.ID = fmt.Sprintf("dlq-%d-%d", time.Now().UnixNano(), len(q.records))
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}

	q.records = append(q.records, record)
	return nil
}

func (q *InMemoryDLQ) Pop(ctx context.Context) (*DeadLetterRecord, error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if len(q.records) == 0 {
		return nil, nil
	}

	record := q.records[0]
	q.records = q.records[1:]
	return record, nil
}

func (q *InMemoryDLQ) Peek(ctx context.Context, limit int) ([]*DeadLetterRecord, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if limit <= 0 || limit > len(q.records) {
		limit = len(q.records)
	}

	result := make([]*DeadLetterRecord, limit)
	copy(result, q.records[:limit])
	return result, nil
}

func (q *InMemoryDLQ) GetByRunID(ctx context.Context, runID string) ([]*DeadLetterRecord, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	var result []*DeadLetterRecord
	for _, r := range q.records {
		if r.RunID == runID {
			result = append(result, r)
		}
	}
	return result, nil
}

func (q *InMemoryDLQ) MarkRetried(ctx context.Context, id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	for _, r := range q.records {
		if r.ID == id {
			r.RetryCount++
			now := time.Now().UTC()
			r.LastRetryAt = &now
			return nil
		}
	}
	return fmt.Errorf("record not found: %s", id)
}

func (q *InMemoryDLQ) Delete(ctx context.Context, id string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	for i, r := range q.records {
		if r.ID == id {
			q.records = append(q.records[:i], q.records[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("record not found: %s", id)
}

func (q *InMemoryDLQ) Count(ctx context.Context) (int, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.records), nil
}

func (q *InMemoryDLQ) CountByReason(ctx context.Context, reason FailureReason) (int, error) {
	q.mu.RLock()
	defer q.mu.RUnlock()

	count := 0
	for _, r := range q.records {
		if r.FailureReason == reason {
			count++
		}
	}
	return count, nil
}
