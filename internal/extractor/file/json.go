package file

import (
	"context"
	"encoding/json"
	"fmt"
	"os"

	"modern-data-quality-pipeline/pkg/logger"
)

const SourceTypeJSON SourceType = "json"

type JSONExtractor struct {
	filePath string
	logger   logger.Logger
}

func NewJSONExtractor(filePath string, log logger.Logger) *JSONExtractor {
	return &JSONExtractor{
		filePath: filePath,
		logger:   log,
	}
}

func (e *JSONExtractor) SourceType() string {
	return string(SourceTypeJSON)
}

func (e *JSONExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data from JSON file", "file", e.filePath)

	file, err := os.Open(e.filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open JSON file: %w", err)
	}
	defer file.Close()

	var data []map[string]interface{}
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&data); err != nil {
		return nil, fmt.Errorf("failed to decode JSON: %w", err)
	}

	if len(data) == 0 {
		return &RawData{
			Headers: []string{},
			Rows:    []map[string]interface{}{},
		}, nil
	}

	headers := make([]string, 0)
	headerSet := make(map[string]bool)
	for _, row := range data {
		for key := range row {
			if !headerSet[key] {
				headers = append(headers, key)
				headerSet[key] = true
			}
		}
	}

	e.logger.Info("JSON extraction completed", "rows", len(data))

	return &RawData{
		Headers: headers,
		Rows:    data,
	}, nil
}
