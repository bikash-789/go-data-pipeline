package loader

import (
	"context"
	"fmt"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/option"

	"modern-data-quality-pipeline/internal/constants"
	"modern-data-quality-pipeline/internal/domain"
	"modern-data-quality-pipeline/internal/domain/entity"
	"modern-data-quality-pipeline/pkg/logger"
)

type BigQueryLoader struct {
	client    *bigquery.Client
	projectID string
	logger    logger.Logger
}

func NewBigQueryLoader(projectID, credentialsPath string, log logger.Logger) (*BigQueryLoader, error) {
	ctx := context.Background()

	var client *bigquery.Client
	var err error

	if credentialsPath != "" {
		client, err = bigquery.NewClient(ctx, projectID, option.WithCredentialsFile(credentialsPath))
	} else {
		client, err = bigquery.NewClient(ctx, projectID)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create BigQuery client: %w", err)
	}

	return &BigQueryLoader{
		client:    client,
		projectID: projectID,
		logger:    log,
	}, nil
}

func (l *BigQueryLoader) LoaderType() LoaderType {
	return LoaderTypeBigQuery
}

func (l *BigQueryLoader) Close() error {
	return l.client.Close()
}

func (l *BigQueryLoader) Load(ctx context.Context, records []domain.Record, config LoadConfig) (*LoadResult, error) {
	startTime := time.Now()
	l.logger.Info("loading records to BigQuery",
		"table", config.DestinationTable,
		"schema", config.Schema,
		"recordCount", len(records),
	)

	if len(records) == 0 {
		return &LoadResult{
			RowsLoaded:  0,
			Destination: fmt.Sprintf("%s.%s.%s", l.projectID, config.Schema, config.DestinationTable),
			Duration:    time.Since(startTime).Milliseconds(),
		}, nil
	}

	dataset := l.client.Dataset(config.Schema)
	table := dataset.Table(config.DestinationTable)

	bqRecords := make([]*BigQueryOrderRecord, 0, len(records))
	for _, record := range records {
		order, ok := record.(*entity.Order)
		if !ok {
			continue
		}
		bqRecords = append(bqRecords, &BigQueryOrderRecord{
			InvoiceNo:          order.InvoiceNo,
			StockCode:          order.StockCode,
			Description:        order.Description,
			Quantity:           order.Quantity,
			InvoiceDate:        order.InvoiceDate,
			UnitPrice:          order.UnitPrice,
			CustomerID:         order.CustomerID,
			Country:            order.Country,
			IngestionTimestamp: order.IngestionTimestamp,
		})
	}

	inserter := table.Inserter()

	batchSize := config.BatchSize
	if batchSize == 0 {
		batchSize = constants.DefaultBatchSize
	}

	rowsLoaded := 0
	rowsFailed := 0

	for i := 0; i < len(bqRecords); i += batchSize {
		end := i + batchSize
		if end > len(bqRecords) {
			end = len(bqRecords)
		}

		batch := bqRecords[i:end]
		if err := inserter.Put(ctx, batch); err != nil {
			l.logger.Error("failed to insert batch",
				"batchStart", i,
				"batchEnd", end,
				"error", err.Error(),
			)
			rowsFailed += len(batch)
			continue
		}

		rowsLoaded += len(batch)
	}

	result := &LoadResult{
		RowsLoaded:  rowsLoaded,
		RowsFailed:  rowsFailed,
		Destination: fmt.Sprintf("%s.%s.%s", l.projectID, config.Schema, config.DestinationTable),
		Duration:    time.Since(startTime).Milliseconds(),
	}

	l.logger.Info("BigQuery load completed",
		"rowsLoaded", result.RowsLoaded,
		"rowsFailed", result.RowsFailed,
		"duration", result.Duration,
	)

	return result, nil
}

type BigQueryOrderRecord struct {
	InvoiceNo          string    `bigquery:"invoice_no"`
	StockCode          string    `bigquery:"stock_code"`
	Description        string    `bigquery:"description"`
	Quantity           int       `bigquery:"quantity"`
	InvoiceDate        time.Time `bigquery:"invoice_date"`
	UnitPrice          float64   `bigquery:"unit_price"`
	CustomerID         string    `bigquery:"customer_id"`
	Country            string    `bigquery:"country"`
	IngestionTimestamp time.Time `bigquery:"ingestion_timestamp"`
}
