package metrics

import (
	"sync"
	"sync/atomic"
	"time"
)

type Counter struct {
	value int64
}

func NewCounter() *Counter {
	return &Counter{}
}

func (c *Counter) Inc() {
	atomic.AddInt64(&c.value, 1)
}

func (c *Counter) Add(delta int64) {
	atomic.AddInt64(&c.value, delta)
}

func (c *Counter) Value() int64 {
	return atomic.LoadInt64(&c.value)
}

type Gauge struct {
	value int64
}

func NewGauge() *Gauge {
	return &Gauge{}
}

func (g *Gauge) Set(value int64) {
	atomic.StoreInt64(&g.value, value)
}

func (g *Gauge) Inc() {
	atomic.AddInt64(&g.value, 1)
}

func (g *Gauge) Dec() {
	atomic.AddInt64(&g.value, -1)
}

func (g *Gauge) Value() int64 {
	return atomic.LoadInt64(&g.value)
}

type Histogram struct {
	values []float64
	mu     sync.RWMutex
}

func NewHistogram() *Histogram {
	return &Histogram{
		values: make([]float64, 0),
	}
}

func (h *Histogram) Observe(value float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.values = append(h.values, value)
}

func (h *Histogram) Count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.values)
}

func (h *Histogram) Sum() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	var sum float64
	for _, v := range h.values {
		sum += v
	}
	return sum
}

func (h *Histogram) Avg() float64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if len(h.values) == 0 {
		return 0
	}
	var sum float64
	for _, v := range h.values {
		sum += v
	}
	return sum / float64(len(h.values))
}

type Timer struct {
	startTime time.Time
	histogram *Histogram
}

func NewTimer(h *Histogram) *Timer {
	return &Timer{
		startTime: time.Now(),
		histogram: h,
	}
}

func (t *Timer) ObserveDuration() time.Duration {
	duration := time.Since(t.startTime)
	if t.histogram != nil {
		t.histogram.Observe(float64(duration.Milliseconds()))
	}
	return duration
}

type PipelineMetrics struct {
	ExtractionsTotal     *Counter
	ExtractionsFailed    *Counter
	ExtractionDuration   *Histogram

	TransformationsTotal   *Counter
	TransformationsFailed  *Counter
	TransformationDuration *Histogram

	ValidationsTotal     *Counter
	ValidationsFailed    *Counter
	ValidationDuration   *Histogram

	LoadsTotal     *Counter
	LoadsFailed    *Counter
	LoadDuration   *Histogram

	RecordsExtracted   *Counter
	RecordsTransformed *Counter
	RecordsValidated   *Counter
	RecordsLoaded      *Counter
	RecordsFailed      *Counter

	RetriesTotal    *Counter
	RetriesSuccess  *Counter
	RetriesFailed   *Counter

	DLQRecordsTotal *Gauge

	ActivePipelines *Gauge
}

func NewPipelineMetrics() *PipelineMetrics {
	return &PipelineMetrics{
		ExtractionsTotal:       NewCounter(),
		ExtractionsFailed:      NewCounter(),
		ExtractionDuration:     NewHistogram(),
		TransformationsTotal:   NewCounter(),
		TransformationsFailed:  NewCounter(),
		TransformationDuration: NewHistogram(),
		ValidationsTotal:       NewCounter(),
		ValidationsFailed:      NewCounter(),
		ValidationDuration:     NewHistogram(),
		LoadsTotal:             NewCounter(),
		LoadsFailed:            NewCounter(),
		LoadDuration:           NewHistogram(),
		RecordsExtracted:       NewCounter(),
		RecordsTransformed:     NewCounter(),
		RecordsValidated:       NewCounter(),
		RecordsLoaded:          NewCounter(),
		RecordsFailed:          NewCounter(),
		RetriesTotal:           NewCounter(),
		RetriesSuccess:         NewCounter(),
		RetriesFailed:          NewCounter(),
		DLQRecordsTotal:        NewGauge(),
		ActivePipelines:        NewGauge(),
	}
}

type MetricsSnapshot struct {
	Timestamp time.Time `json:"timestamp"`

	ExtractionsTotal      int64   `json:"extractions_total"`
	ExtractionsFailed     int64   `json:"extractions_failed"`
	ExtractionAvgDuration float64 `json:"extraction_avg_duration_ms"`

	TransformationsTotal      int64   `json:"transformations_total"`
	TransformationsFailed     int64   `json:"transformations_failed"`
	TransformationAvgDuration float64 `json:"transformation_avg_duration_ms"`

	ValidationsTotal      int64   `json:"validations_total"`
	ValidationsFailed     int64   `json:"validations_failed"`
	ValidationAvgDuration float64 `json:"validation_avg_duration_ms"`

	LoadsTotal      int64   `json:"loads_total"`
	LoadsFailed     int64   `json:"loads_failed"`
	LoadAvgDuration float64 `json:"load_avg_duration_ms"`

	RecordsExtracted   int64 `json:"records_extracted"`
	RecordsTransformed int64 `json:"records_transformed"`
	RecordsValidated   int64 `json:"records_validated"`
	RecordsLoaded      int64 `json:"records_loaded"`
	RecordsFailed      int64 `json:"records_failed"`

	RetriesTotal   int64 `json:"retries_total"`
	RetriesSuccess int64 `json:"retries_success"`
	RetriesFailed  int64 `json:"retries_failed"`

	DLQRecordsTotal int64 `json:"dlq_records_total"`
	ActivePipelines int64 `json:"active_pipelines"`
}

func (m *PipelineMetrics) Snapshot() *MetricsSnapshot {
	return &MetricsSnapshot{
		Timestamp:                 time.Now().UTC(),
		ExtractionsTotal:          m.ExtractionsTotal.Value(),
		ExtractionsFailed:         m.ExtractionsFailed.Value(),
		ExtractionAvgDuration:     m.ExtractionDuration.Avg(),
		TransformationsTotal:      m.TransformationsTotal.Value(),
		TransformationsFailed:     m.TransformationsFailed.Value(),
		TransformationAvgDuration: m.TransformationDuration.Avg(),
		ValidationsTotal:          m.ValidationsTotal.Value(),
		ValidationsFailed:         m.ValidationsFailed.Value(),
		ValidationAvgDuration:     m.ValidationDuration.Avg(),
		LoadsTotal:                m.LoadsTotal.Value(),
		LoadsFailed:               m.LoadsFailed.Value(),
		LoadAvgDuration:           m.LoadDuration.Avg(),
		RecordsExtracted:          m.RecordsExtracted.Value(),
		RecordsTransformed:        m.RecordsTransformed.Value(),
		RecordsValidated:          m.RecordsValidated.Value(),
		RecordsLoaded:             m.RecordsLoaded.Value(),
		RecordsFailed:             m.RecordsFailed.Value(),
		RetriesTotal:              m.RetriesTotal.Value(),
		RetriesSuccess:            m.RetriesSuccess.Value(),
		RetriesFailed:             m.RetriesFailed.Value(),
		DLQRecordsTotal:           m.DLQRecordsTotal.Value(),
		ActivePipelines:           m.ActivePipelines.Value(),
	}
}

var globalMetrics *PipelineMetrics
var metricsOnce sync.Once

func Global() *PipelineMetrics {
	metricsOnce.Do(func() {
		globalMetrics = NewPipelineMetrics()
	})
	return globalMetrics
}

