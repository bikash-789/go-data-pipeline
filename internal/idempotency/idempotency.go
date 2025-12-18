package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
)

type IdempotencyKey string

type RecordChecksum struct {
	Key       IdempotencyKey
	Checksum  string
	CreatedAt time.Time
}

func GenerateKey(source string, runID string, timestamp time.Time) IdempotencyKey {
	data := fmt.Sprintf("%s:%s", source, runID)
	hash := sha256.Sum256([]byte(data))
	return IdempotencyKey(hex.EncodeToString(hash[:16]))
}

func GenerateRecordChecksum(record map[string]interface{}, keyFields []string) string {
	var parts []string

	if len(keyFields) > 0 {
		for _, field := range keyFields {
			if val, ok := record[field]; ok {
				parts = append(parts, fmt.Sprintf("%s=%v", field, val))
			}
		}
	} else {
		keys := make([]string, 0, len(record))
		for k := range record {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%v", k, record[k]))
		}
	}

	data := strings.Join(parts, "|")
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:])
}

type DeduplicationResult struct {
	UniqueRecords  []map[string]interface{}
	DuplicateCount int
	DuplicateKeys  []string
}

func DeduplicateRecords(records []map[string]interface{}, keyFields []string) *DeduplicationResult {
	seen := make(map[string]bool)
	result := &DeduplicationResult{
		UniqueRecords: make([]map[string]interface{}, 0, len(records)),
		DuplicateKeys: make([]string, 0),
	}

	for _, record := range records {
		checksum := GenerateRecordChecksum(record, keyFields)
		if seen[checksum] {
			result.DuplicateCount++
			result.DuplicateKeys = append(result.DuplicateKeys, checksum)
			continue
		}
		seen[checksum] = true
		result.UniqueRecords = append(result.UniqueRecords, record)
	}

	return result
}
