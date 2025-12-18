package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"modern-data-quality-pipeline/pkg/logger"
)

type Exporter interface {
	Export(ctx context.Context, snapshot *MetricsSnapshot) error
	Start(ctx context.Context) error
	Stop() error
}

type LogExporter struct {
	logger   logger.Logger
	interval time.Duration
	metrics  *PipelineMetrics
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func NewLogExporter(log logger.Logger, metrics *PipelineMetrics, interval time.Duration) *LogExporter {
	return &LogExporter{
		logger:   log,
		interval: interval,
		metrics:  metrics,
		stopCh:   make(chan struct{}),
	}
}

func (e *LogExporter) Export(ctx context.Context, snapshot *MetricsSnapshot) error {
	e.logger.Info("pipeline metrics",
		"extractions_total", snapshot.ExtractionsTotal,
		"extractions_failed", snapshot.ExtractionsFailed,
		"extraction_avg_ms", fmt.Sprintf("%.2f", snapshot.ExtractionAvgDuration),
		"records_extracted", snapshot.RecordsExtracted,
		"records_loaded", snapshot.RecordsLoaded,
		"records_failed", snapshot.RecordsFailed,
		"retries_total", snapshot.RetriesTotal,
		"dlq_total", snapshot.DLQRecordsTotal,
		"active_pipelines", snapshot.ActivePipelines,
	)
	return nil
}

func (e *LogExporter) Start(ctx context.Context) error {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(e.interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-e.stopCh:
				return
			case <-ticker.C:
				snapshot := e.metrics.Snapshot()
				e.Export(ctx, snapshot)
			}
		}
	}()
	return nil
}

func (e *LogExporter) Stop() error {
	close(e.stopCh)
	e.wg.Wait()
	return nil
}

type HTTPExporter struct {
	server  *http.Server
	metrics *PipelineMetrics
	port    int
}

func NewHTTPExporter(metrics *PipelineMetrics, port int) *HTTPExporter {
	return &HTTPExporter{
		metrics: metrics,
		port:    port,
	}
}

func (e *HTTPExporter) Export(ctx context.Context, snapshot *MetricsSnapshot) error {
	return nil
}

func (e *HTTPExporter) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		snapshot := e.metrics.Snapshot()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(snapshot)
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"healthy"}`))
	})

	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ready"}`))
	})

	e.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", e.port),
		Handler: mux,
	}

	go func() {
		if err := e.server.ListenAndServe(); err != http.ErrServerClosed {
			fmt.Printf("HTTP metrics server error: %v\n", err)
		}
	}()

	return nil
}

func (e *HTTPExporter) Stop() error {
	if e.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return e.server.Shutdown(ctx)
	}
	return nil
}

type PrometheusExporter struct {
	metrics *PipelineMetrics
	port    int
	server  *http.Server
}

func NewPrometheusExporter(metrics *PipelineMetrics, port int) *PrometheusExporter {
	return &PrometheusExporter{
		metrics: metrics,
		port:    port,
	}
}

func (e *PrometheusExporter) Export(ctx context.Context, snapshot *MetricsSnapshot) error {
	return nil
}

func (e *PrometheusExporter) Start(ctx context.Context) error {
	mux := http.NewServeMux()

	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		snapshot := e.metrics.Snapshot()
		w.Header().Set("Content-Type", "text/plain")

		fmt.Fprintf(w, "# HELP pipeline_extractions_total Total number of extractions\n")
		fmt.Fprintf(w, "# TYPE pipeline_extractions_total counter\n")
		fmt.Fprintf(w, "pipeline_extractions_total %d\n", snapshot.ExtractionsTotal)

		fmt.Fprintf(w, "# HELP pipeline_extractions_failed Total number of failed extractions\n")
		fmt.Fprintf(w, "# TYPE pipeline_extractions_failed counter\n")
		fmt.Fprintf(w, "pipeline_extractions_failed %d\n", snapshot.ExtractionsFailed)

		fmt.Fprintf(w, "# HELP pipeline_extraction_duration_avg_ms Average extraction duration in milliseconds\n")
		fmt.Fprintf(w, "# TYPE pipeline_extraction_duration_avg_ms gauge\n")
		fmt.Fprintf(w, "pipeline_extraction_duration_avg_ms %.2f\n", snapshot.ExtractionAvgDuration)

		fmt.Fprintf(w, "# HELP pipeline_transformations_total Total number of transformations\n")
		fmt.Fprintf(w, "# TYPE pipeline_transformations_total counter\n")
		fmt.Fprintf(w, "pipeline_transformations_total %d\n", snapshot.TransformationsTotal)

		fmt.Fprintf(w, "# HELP pipeline_validations_total Total number of validations\n")
		fmt.Fprintf(w, "# TYPE pipeline_validations_total counter\n")
		fmt.Fprintf(w, "pipeline_validations_total %d\n", snapshot.ValidationsTotal)

		fmt.Fprintf(w, "# HELP pipeline_loads_total Total number of loads\n")
		fmt.Fprintf(w, "# TYPE pipeline_loads_total counter\n")
		fmt.Fprintf(w, "pipeline_loads_total %d\n", snapshot.LoadsTotal)

		fmt.Fprintf(w, "# HELP pipeline_loads_failed Total number of failed loads\n")
		fmt.Fprintf(w, "# TYPE pipeline_loads_failed counter\n")
		fmt.Fprintf(w, "pipeline_loads_failed %d\n", snapshot.LoadsFailed)

		fmt.Fprintf(w, "# HELP pipeline_records_extracted Total records extracted\n")
		fmt.Fprintf(w, "# TYPE pipeline_records_extracted counter\n")
		fmt.Fprintf(w, "pipeline_records_extracted %d\n", snapshot.RecordsExtracted)

		fmt.Fprintf(w, "# HELP pipeline_records_loaded Total records loaded\n")
		fmt.Fprintf(w, "# TYPE pipeline_records_loaded counter\n")
		fmt.Fprintf(w, "pipeline_records_loaded %d\n", snapshot.RecordsLoaded)

		fmt.Fprintf(w, "# HELP pipeline_records_failed Total records failed\n")
		fmt.Fprintf(w, "# TYPE pipeline_records_failed counter\n")
		fmt.Fprintf(w, "pipeline_records_failed %d\n", snapshot.RecordsFailed)

		fmt.Fprintf(w, "# HELP pipeline_retries_total Total number of retries\n")
		fmt.Fprintf(w, "# TYPE pipeline_retries_total counter\n")
		fmt.Fprintf(w, "pipeline_retries_total %d\n", snapshot.RetriesTotal)

		fmt.Fprintf(w, "# HELP pipeline_dlq_records_total Current DLQ size\n")
		fmt.Fprintf(w, "# TYPE pipeline_dlq_records_total gauge\n")
		fmt.Fprintf(w, "pipeline_dlq_records_total %d\n", snapshot.DLQRecordsTotal)

		fmt.Fprintf(w, "# HELP pipeline_active_pipelines Current active pipelines\n")
		fmt.Fprintf(w, "# TYPE pipeline_active_pipelines gauge\n")
		fmt.Fprintf(w, "pipeline_active_pipelines %d\n", snapshot.ActivePipelines)
	})

	e.server = &http.Server{
		Addr:    fmt.Sprintf(":%d", e.port),
		Handler: mux,
	}

	go func() {
		if err := e.server.ListenAndServe(); err != http.ErrServerClosed {
			fmt.Printf("Prometheus metrics server error: %v\n", err)
		}
	}()

	return nil
}

func (e *PrometheusExporter) Stop() error {
	if e.server != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return e.server.Shutdown(ctx)
	}
	return nil
}

