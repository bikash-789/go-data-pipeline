package file

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"

	"modern-data-quality-pipeline/pkg/logger"
)

type SourceType string

const SourceTypeCSV SourceType = "csv"

type RawData struct {
	Headers []string
	Rows    []map[string]interface{}
}

type CSVExtractor struct {
	filePath string
	logger   logger.Logger
}

func NewCSVExtractor(filePath string, log logger.Logger) *CSVExtractor {
	return &CSVExtractor{
		filePath: filePath,
		logger:   log,
	}
}

func (e *CSVExtractor) SourceType() string {
	return string(SourceTypeCSV)
}

func (e *CSVExtractor) Extract(ctx context.Context) (*RawData, error) {
	e.logger.Info("extracting data from CSV file", "file", e.filePath)

	file, err := os.Open(e.filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open CSV file: %w", err)
	}
	defer file.Close()

	reader := csv.NewReader(file)
	records, err := reader.ReadAll()
	if err != nil {
		return nil, fmt.Errorf("failed to read CSV: %w", err)
	}

	if len(records) == 0 {
		return &RawData{
			Headers: []string{},
			Rows:    []map[string]interface{}{},
		}, nil
	}

	headers := records[0]
	rows := make([]map[string]interface{}, 0, len(records)-1)

	for i := 1; i < len(records); i++ {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		default:
		}

		row := make(map[string]interface{})
		for j, header := range headers {
			if j < len(records[i]) {
				row[header] = records[i][j]
			}
		}
		rows = append(rows, row)
	}

	e.logger.Info("CSV extraction completed", "rows", len(rows))

	return &RawData{
		Headers: headers,
		Rows:    rows,
	}, nil
}
