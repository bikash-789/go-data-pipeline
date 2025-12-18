package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/lib/pq"

	"modern-data-quality-pipeline/pkg/metrics"
)

const (
	defaultPort            = 8080
	defaultShutdownTimeout = 10 * time.Second
)

type DashboardServer struct {
	server             *http.Server
	metrics            *metrics.PipelineMetrics
	metricsStore       metrics.MetricsStore
	db                 *sql.DB
	port               int
	externalMetricsURL string
}

func NewDashboardServer(port int) *DashboardServer {
	return &DashboardServer{
		metrics: metrics.Global(),
		port:    port,
	}
}

func (s *DashboardServer) Start() error {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/metrics", s.handleMetrics)
	mux.HandleFunc("/api/metrics/history", s.handleMetricsHistory)
	mux.HandleFunc("/api/metrics/runs", s.handlePipelineRuns)
	mux.HandleFunc("/api/metrics/run/", s.handleRunMetrics)
	mux.HandleFunc("/api/checkpoints", s.handleCheckpoints)
	mux.HandleFunc("/api/health", s.handleHealth)
	mux.HandleFunc("/", s.serveDashboard)

	s.server = &http.Server{
		Addr:         fmt.Sprintf(":%d", s.port),
		Handler:      mux,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	fmt.Printf("🚀 Dashboard server starting on http://localhost:%d\n", s.port)
	fmt.Printf("📊 Metrics API: http://localhost:%d/api/metrics\n", s.port)
	fmt.Printf("📜 History API: http://localhost:%d/api/metrics/runs\n", s.port)
	fmt.Printf("💚 Health check: http://localhost:%d/api/health\n", s.port)

	return s.server.ListenAndServe()
}

func (s *DashboardServer) Stop(ctx context.Context) error {
	if s.metricsStore != nil {
		s.metricsStore.Close()
	}
	if s.db != nil {
		s.db.Close()
	}
	return s.server.Shutdown(ctx)
}

func (s *DashboardServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if s.externalMetricsURL != "" {
		resp, err := http.Get(s.externalMetricsURL)
		if err != nil {
			http.Error(w, fmt.Sprintf("failed to fetch external metrics: %v", err), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		return
	}

	snapshot := s.metrics.Snapshot()
	if err := json.NewEncoder(w).Encode(snapshot); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *DashboardServer) handleMetricsHistory(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if s.metricsStore != nil {
		since := time.Now().Add(-24 * time.Hour)
		snapshots, err := s.metricsStore.GetHistory(r.Context(), since)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := json.NewEncoder(w).Encode(snapshots); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	snapshot := s.metrics.Snapshot()
	if err := json.NewEncoder(w).Encode([]any{snapshot}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *DashboardServer) handlePipelineRuns(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if s.metricsStore != nil {
		runs, err := s.metricsStore.GetPipelineRuns(r.Context(), 50)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := json.NewEncoder(w).Encode(runs); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	if err := json.NewEncoder(w).Encode([]any{}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *DashboardServer) handleRunMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	runID := r.URL.Path[len("/api/metrics/run/"):]
	if runID == "" {
		http.Error(w, "run_id required", http.StatusBadRequest)
		return
	}

	if s.metricsStore != nil {
		snapshots, err := s.metricsStore.GetByRunID(r.Context(), runID)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := json.NewEncoder(w).Encode(snapshots); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	if err := json.NewEncoder(w).Encode([]any{}); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

type CheckpointResponse struct {
	RunID            string     `json:"run_id"`
	State            string     `json:"state"`
	ProcessedRecords int        `json:"processed_records"`
	TotalRecords     int        `json:"total_records"`
	StartedAt        time.Time  `json:"started_at"`
	CompletedAt      *time.Time `json:"completed_at,omitempty"`
	ErrorMessage     string     `json:"error_message,omitempty"`
	Duration         int64      `json:"duration_ms"`
}

func (s *DashboardServer) handleCheckpoints(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if s.db == nil {
		if err := json.NewEncoder(w).Encode([]any{}); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
		return
	}

	query := `
		SELECT run_id, state, processed_records, total_records, 
			   started_at, completed_at, COALESCE(error_message, '')
		FROM pipeline_checkpoints 
		ORDER BY started_at DESC 
		LIMIT 50
	`

	rows, err := s.db.QueryContext(r.Context(), query)
	if err != nil {
		http.Error(w, fmt.Sprintf("failed to query checkpoints: %v", err), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	var checkpoints []CheckpointResponse
	for rows.Next() {
		var cp CheckpointResponse
		var completedAt sql.NullTime

		if err := rows.Scan(
			&cp.RunID, &cp.State, &cp.ProcessedRecords, &cp.TotalRecords,
			&cp.StartedAt, &completedAt, &cp.ErrorMessage,
		); err != nil {
			continue
		}

		if completedAt.Valid {
			cp.CompletedAt = &completedAt.Time
			cp.Duration = completedAt.Time.Sub(cp.StartedAt).Milliseconds()
		}

		checkpoints = append(checkpoints, cp)
	}

	if err := json.NewEncoder(w).Encode(checkpoints); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *DashboardServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	dbStatus := "not configured"
	if s.db != nil || s.metricsStore != nil {
		dbStatus = "connected"
	}

	response := map[string]any{
		"status":    "healthy",
		"timestamp": time.Now().UTC(),
		"uptime":    time.Since(startTime).String(),
		"database":  dbStatus,
	}

	if err := json.NewEncoder(w).Encode(response); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func (s *DashboardServer) serveDashboard(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(dashboardHTML))
}

var startTime = time.Now()

var dashboardHTML = `<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Pipeline Metrics Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&family=Outfit:wght@400;500;600;700&display=swap');
        
        * { margin: 0; padding: 0; box-sizing: border-box; }
        
        :root {
            --bg-primary: #0f0f12;
            --bg-secondary: #18181b;
            --bg-card: #1c1c21;
            --bg-card-hover: #242429;
            --border-color: #2a2a30;
            --text-primary: #fafafa;
            --text-secondary: #a1a1aa;
            --text-muted: #71717a;
            --accent-cyan: #22d3ee;
            --accent-emerald: #34d399;
            --accent-amber: #fbbf24;
            --accent-rose: #fb7185;
            --accent-violet: #a78bfa;
            --accent-blue: #60a5fa;
            --gradient-1: linear-gradient(135deg, #22d3ee 0%, #3b82f6 100%);
            --gradient-2: linear-gradient(135deg, #34d399 0%, #22d3ee 100%);
            --gradient-3: linear-gradient(135deg, #fbbf24 0%, #fb7185 100%);
        }
        
        body {
            font-family: 'Outfit', -apple-system, sans-serif;
            background: var(--bg-primary);
            color: var(--text-primary);
            min-height: 100vh;
            background-image: 
                radial-gradient(ellipse at top, rgba(34, 211, 238, 0.05) 0%, transparent 50%),
                radial-gradient(ellipse at bottom right, rgba(167, 139, 250, 0.05) 0%, transparent 50%);
        }
        
        .dashboard { max-width: 1600px; margin: 0 auto; padding: 1.5rem; }
        
        header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 2rem;
            padding-bottom: 1rem;
            border-bottom: 1px solid var(--border-color);
        }
        
        .logo { display: flex; align-items: center; gap: 0.75rem; }
        
        .logo-icon {
            width: 44px; height: 44px;
            background: var(--gradient-1);
            border-radius: 10px;
            display: flex; align-items: center; justify-content: center;
            font-size: 1.25rem;
        }
        
        h1 {
            font-size: 1.5rem; font-weight: 700;
            background: var(--gradient-1);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
        }
        
        .tabs {
            display: flex; gap: 0.5rem;
            background: var(--bg-secondary);
            padding: 0.25rem; border-radius: 10px;
        }
        
        .tab {
            padding: 0.5rem 1rem;
            background: transparent; border: none;
            color: var(--text-secondary);
            cursor: pointer; border-radius: 8px;
            font-family: inherit; font-size: 0.875rem;
            transition: all 0.2s;
        }
        
        .tab.active {
            background: var(--bg-card);
            color: var(--text-primary);
        }
        
        .tab:hover:not(.active) { color: var(--text-primary); }
        
        .status-badge {
            display: flex; align-items: center; gap: 0.5rem;
            padding: 0.5rem 1rem;
            background: var(--bg-card);
            border-radius: 9999px;
            font-size: 0.875rem;
            border: 1px solid var(--border-color);
        }
        
        .status-dot {
            width: 8px; height: 8px;
            border-radius: 50%;
            animation: pulse 2s infinite;
        }
        
        .status-dot.connected { background: var(--accent-emerald); }
        .status-dot.disconnected { background: var(--accent-rose); }
        
        @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.5; } }
        
        .view { display: none; }
        .view.active { display: block; }
        
        .metrics-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
            gap: 1rem;
            margin-bottom: 1.5rem;
        }
        
        .metric-card {
            background: var(--bg-card);
            border-radius: 12px;
            padding: 1.25rem;
            border: 1px solid var(--border-color);
            transition: all 0.2s;
            position: relative;
            overflow: hidden;
        }
        
        .metric-card::before {
            content: '';
            position: absolute;
            top: 0; left: 0; right: 0;
            height: 2px;
            background: var(--card-accent, var(--gradient-1));
        }
        
        .metric-card:hover {
            transform: translateY(-2px);
            border-color: rgba(34, 211, 238, 0.3);
        }
        
        .metric-card.cyan { --card-accent: var(--gradient-1); }
        .metric-card.emerald { --card-accent: var(--gradient-2); }
        .metric-card.amber { --card-accent: var(--gradient-3); }
        .metric-card.violet { --card-accent: linear-gradient(135deg, #a78bfa 0%, #ec4899 100%); }
        
        .metric-header {
            display: flex;
            justify-content: space-between;
            align-items: flex-start;
            margin-bottom: 0.75rem;
        }
        
        .metric-label {
            font-size: 0.75rem;
            color: var(--text-secondary);
            font-weight: 500;
            text-transform: uppercase;
            letter-spacing: 0.05em;
        }
        
        .metric-icon {
            width: 36px; height: 36px;
            border-radius: 8px;
            display: flex; align-items: center; justify-content: center;
            font-size: 1.125rem;
            background: rgba(34, 211, 238, 0.1);
        }
        
        .metric-value {
            font-family: 'JetBrains Mono', monospace;
            font-size: 2rem;
            font-weight: 700;
            line-height: 1;
            margin-bottom: 0.25rem;
        }
        
        .metric-value.cyan { color: var(--accent-cyan); }
        .metric-value.emerald { color: var(--accent-emerald); }
        .metric-value.amber { color: var(--accent-amber); }
        .metric-value.rose { color: var(--accent-rose); }
        .metric-value.violet { color: var(--accent-violet); }
        
        .metric-subtitle {
            font-size: 0.7rem;
            color: var(--text-muted);
        }
        
        .charts-section {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(450px, 1fr));
            gap: 1rem;
            margin-bottom: 1.5rem;
        }
        
        .chart-card {
            background: var(--bg-card);
            border-radius: 12px;
            padding: 1.25rem;
            border: 1px solid var(--border-color);
        }
        
        .chart-title {
            font-size: 0.875rem;
            font-weight: 600;
            margin-bottom: 1rem;
            color: var(--text-primary);
        }
        
        .chart-container { height: 240px; position: relative; }
        
        .pipeline-flow {
            background: var(--bg-card);
            border-radius: 12px;
            padding: 1.25rem;
            border: 1px solid var(--border-color);
            margin-bottom: 1.5rem;
        }
        
        .flow-header {
            font-size: 0.875rem;
            font-weight: 600;
            margin-bottom: 1rem;
        }
        
        .stages-flow {
            display: flex;
            align-items: center;
            justify-content: space-between;
            flex-wrap: wrap;
            gap: 0.75rem;
        }
        
        .stage {
            flex: 1;
            min-width: 120px;
            text-align: center;
            padding: 1rem;
            background: var(--bg-secondary);
            border-radius: 10px;
            border: 1px solid var(--border-color);
        }
        
        .stage-icon { font-size: 1.25rem; margin-bottom: 0.25rem; }
        
        .stage-name {
            font-size: 0.65rem;
            color: var(--text-secondary);
            text-transform: uppercase;
            letter-spacing: 0.05em;
            margin-bottom: 0.25rem;
        }
        
        .stage-value {
            font-family: 'JetBrains Mono', monospace;
            font-size: 1.25rem;
            font-weight: 700;
            color: var(--text-primary);
        }
        
        .stage-arrow { color: var(--text-muted); font-size: 1.25rem; }
        
        .runs-table {
            background: var(--bg-card);
            border-radius: 12px;
            border: 1px solid var(--border-color);
            overflow: hidden;
        }
        
        .table-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            padding: 1rem 1.25rem;
            border-bottom: 1px solid var(--border-color);
        }
        
        .table-title {
            font-size: 0.875rem;
            font-weight: 600;
        }
        
        table { width: 100%; border-collapse: collapse; }
        
        th {
            text-align: left;
            padding: 0.75rem 1.25rem;
            font-size: 0.7rem;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: var(--text-muted);
            background: var(--bg-secondary);
            border-bottom: 1px solid var(--border-color);
        }
        
        td {
            padding: 0.875rem 1.25rem;
            font-size: 0.875rem;
            border-bottom: 1px solid var(--border-color);
        }
        
        tr:last-child td { border-bottom: none; }
        
        tr:hover td { background: var(--bg-card-hover); }
        
        .run-id {
            font-family: 'JetBrains Mono', monospace;
            font-size: 0.75rem;
            color: var(--accent-cyan);
        }
        
        .status-pill {
            display: inline-flex;
            align-items: center;
            gap: 0.25rem;
            padding: 0.25rem 0.5rem;
            border-radius: 9999px;
            font-size: 0.7rem;
            font-weight: 500;
        }
        
        .status-pill.success { background: rgba(52, 211, 153, 0.1); color: var(--accent-emerald); }
        .status-pill.failed { background: rgba(251, 113, 133, 0.1); color: var(--accent-rose); }
        .status-pill.running { background: rgba(34, 211, 238, 0.1); color: var(--accent-cyan); }
        
        .last-updated {
            text-align: center;
            padding: 1rem;
            color: var(--text-muted);
            font-size: 0.75rem;
            font-family: 'JetBrains Mono', monospace;
        }
        
        .empty-state {
            text-align: center;
            padding: 3rem;
            color: var(--text-muted);
        }
        
        .empty-state-icon { font-size: 3rem; margin-bottom: 1rem; }
        
        @media (max-width: 768px) {
            .dashboard { padding: 1rem; }
            .metrics-grid { grid-template-columns: 1fr 1fr; }
            .charts-section { grid-template-columns: 1fr; }
            .metric-value { font-size: 1.5rem; }
            header { flex-direction: column; gap: 1rem; align-items: stretch; }
        }
    </style>
</head>
<body>
    <div class="dashboard">
        <header>
            <div class="logo">
                <div class="logo-icon">📊</div>
                <h1>Pipeline Metrics</h1>
            </div>
            <div class="tabs">
                <button class="tab active" onclick="showView('live')">Live</button>
                <button class="tab" onclick="showView('history')">History</button>
            </div>
            <div class="status-badge">
                <span class="status-dot connected" id="statusDot"></span>
                <span id="connectionStatus">Connected</span>
            </div>
        </header>

        <div id="liveView" class="view active">
            <div class="metrics-grid">
                <div class="metric-card cyan">
                    <div class="metric-header">
                        <span class="metric-label">Records Extracted</span>
                        <div class="metric-icon">📥</div>
                    </div>
                    <div class="metric-value cyan" id="recordsExtracted">0</div>
                    <div class="metric-subtitle">Total from source</div>
                </div>
                
                <div class="metric-card emerald">
                    <div class="metric-header">
                        <span class="metric-label">Records Loaded</span>
                        <div class="metric-icon">✅</div>
                    </div>
                    <div class="metric-value emerald" id="recordsLoaded">0</div>
                    <div class="metric-subtitle">Successfully processed</div>
                </div>
                
                <div class="metric-card amber">
                    <div class="metric-header">
                        <span class="metric-label">Records Failed</span>
                        <div class="metric-icon">⚠️</div>
                    </div>
                    <div class="metric-value amber" id="recordsFailed">0</div>
                    <div class="metric-subtitle">Sent to DLQ</div>
                </div>
                
                <div class="metric-card violet">
                    <div class="metric-header">
                        <span class="metric-label">Active Pipelines</span>
                        <div class="metric-icon">🔄</div>
                    </div>
                    <div class="metric-value violet" id="activePipelines">0</div>
                    <div class="metric-subtitle">Currently running</div>
                </div>
            </div>

            <div class="pipeline-flow">
                <div class="flow-header">📈 Pipeline Flow</div>
                <div class="stages-flow">
                    <div class="stage">
                        <div class="stage-icon">📥</div>
                        <div class="stage-name">Extract</div>
                        <div class="stage-value" id="extractionsTotal">0</div>
                    </div>
                    <div class="stage-arrow">→</div>
                    <div class="stage">
                        <div class="stage-icon">🔄</div>
                        <div class="stage-name">Transform</div>
                        <div class="stage-value" id="transformationsTotal">0</div>
                    </div>
                    <div class="stage-arrow">→</div>
                    <div class="stage">
                        <div class="stage-icon">✓</div>
                        <div class="stage-name">Validate</div>
                        <div class="stage-value" id="validationsTotal">0</div>
                    </div>
                    <div class="stage-arrow">→</div>
                    <div class="stage">
                        <div class="stage-icon">💾</div>
                        <div class="stage-name">Load</div>
                        <div class="stage-value" id="loadsTotal">0</div>
                    </div>
                </div>
            </div>

            <div class="charts-section">
                <div class="chart-card">
                    <div class="chart-title">📊 Records Over Time</div>
                    <div class="chart-container">
                        <canvas id="recordsChart"></canvas>
                    </div>
                </div>
                
                <div class="chart-card">
                    <div class="chart-title">⏱️ Stage Durations (ms)</div>
                    <div class="chart-container">
                        <canvas id="durationsChart"></canvas>
                    </div>
                </div>
            </div>

            <div class="metrics-grid">
                <div class="metric-card cyan">
                    <div class="metric-header">
                        <span class="metric-label">Avg Extract Time</span>
                        <div class="metric-icon">⏱️</div>
                    </div>
                    <div class="metric-value cyan" id="extractDuration">0<span style="font-size:0.875rem">ms</span></div>
                </div>
                
                <div class="metric-card emerald">
                    <div class="metric-header">
                        <span class="metric-label">Avg Transform Time</span>
                        <div class="metric-icon">⏱️</div>
                    </div>
                    <div class="metric-value emerald" id="transformDuration">0<span style="font-size:0.875rem">ms</span></div>
                </div>
                
                <div class="metric-card amber">
                    <div class="metric-header">
                        <span class="metric-label">Total Retries</span>
                        <div class="metric-icon">🔁</div>
                    </div>
                    <div class="metric-value amber" id="retriesTotal">0</div>
                </div>
                
                <div class="metric-card violet">
                    <div class="metric-header">
                        <span class="metric-label">DLQ Size</span>
                        <div class="metric-icon">📋</div>
                    </div>
                    <div class="metric-value violet" id="dlqTotal">0</div>
                </div>
            </div>
        </div>

        <div id="historyView" class="view">
            <div class="runs-table">
                <div class="table-header">
                    <div class="table-title">📜 Pipeline Run History</div>
                </div>
                <table>
                    <thead>
                        <tr>
                            <th>Run ID</th>
                            <th>Started</th>
                            <th>Duration</th>
                            <th>Extracted</th>
                            <th>Loaded</th>
                            <th>Failed</th>
                            <th>Status</th>
                        </tr>
                    </thead>
                    <tbody id="runsTableBody">
                        <tr>
                            <td colspan="7" class="empty-state">
                                <div class="empty-state-icon">📭</div>
                                <div>No pipeline runs recorded yet</div>
                                <div style="font-size: 0.75rem; margin-top: 0.5rem;">
                                    Run pipeline with PostgreSQL to see history
                                </div>
                            </td>
                        </tr>
                    </tbody>
                </table>
            </div>
        </div>

        <div class="last-updated">
            Last updated: <span id="lastUpdated">--</span>
        </div>
    </div>

    <script>
        const chartConfig = {
            responsive: true,
            maintainAspectRatio: false,
            plugins: {
                legend: { labels: { color: '#a1a1aa', font: { family: 'Outfit' } } }
            },
            scales: {
                x: { grid: { color: '#2a2a30' }, ticks: { color: '#71717a' } },
                y: { grid: { color: '#2a2a30' }, ticks: { color: '#71717a' }, beginAtZero: true }
            }
        };

        const recordsHistory = { labels: [], extracted: [], loaded: [], failed: [] };
        const maxDataPoints = 30;

        const recordsChart = new Chart(document.getElementById('recordsChart'), {
            type: 'line',
            data: {
                labels: recordsHistory.labels,
                datasets: [
                    { label: 'Extracted', data: recordsHistory.extracted, borderColor: '#22d3ee', backgroundColor: 'rgba(34, 211, 238, 0.1)', fill: true, tension: 0.4 },
                    { label: 'Loaded', data: recordsHistory.loaded, borderColor: '#34d399', backgroundColor: 'rgba(52, 211, 153, 0.1)', fill: true, tension: 0.4 },
                    { label: 'Failed', data: recordsHistory.failed, borderColor: '#fb7185', backgroundColor: 'rgba(251, 113, 133, 0.1)', fill: true, tension: 0.4 }
                ]
            },
            options: chartConfig
        });

        const durationsChart = new Chart(document.getElementById('durationsChart'), {
            type: 'bar',
            data: {
                labels: ['Extract', 'Transform', 'Validate', 'Load'],
                datasets: [{ label: 'Duration (ms)', data: [0, 0, 0, 0], backgroundColor: ['#22d3ee', '#34d399', '#fbbf24', '#a78bfa'], borderRadius: 6 }]
            },
            options: { ...chartConfig, plugins: { ...chartConfig.plugins, legend: { display: false } } }
        });

        function showView(view) {
            document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
            document.querySelectorAll('.view').forEach(v => v.classList.remove('active'));
            event.target.classList.add('active');
            document.getElementById(view + 'View').classList.add('active');
            
            if (view === 'history') fetchPipelineRuns();
        }

        function formatNumber(num) {
            if (num >= 1000000) return (num / 1000000).toFixed(1) + 'M';
            if (num >= 1000) return (num / 1000).toFixed(1) + 'K';
            return num.toString();
        }

        function formatDuration(ms) {
            if (ms >= 60000) return (ms / 60000).toFixed(1) + 'm';
            if (ms >= 1000) return (ms / 1000).toFixed(1) + 's';
            return ms + 'ms';
        }

        async function fetchMetrics() {
            try {
                const response = await fetch('/api/metrics');
                const data = await response.json();
                
                document.getElementById('recordsExtracted').textContent = formatNumber(data.records_extracted);
                document.getElementById('recordsLoaded').textContent = formatNumber(data.records_loaded);
                document.getElementById('recordsFailed').textContent = formatNumber(data.records_failed);
                document.getElementById('activePipelines').textContent = data.active_pipelines;
                
                document.getElementById('extractionsTotal').textContent = data.extractions_total;
                document.getElementById('transformationsTotal').textContent = data.transformations_total;
                document.getElementById('validationsTotal').textContent = data.validations_total;
                document.getElementById('loadsTotal').textContent = data.loads_total;
                
                document.getElementById('extractDuration').innerHTML = data.extraction_avg_duration_ms.toFixed(0) + '<span style="font-size:0.875rem">ms</span>';
                document.getElementById('transformDuration').innerHTML = data.transformation_avg_duration_ms.toFixed(0) + '<span style="font-size:0.875rem">ms</span>';
                document.getElementById('retriesTotal').textContent = data.retries_total;
                document.getElementById('dlqTotal').textContent = data.dlq_records_total;
                
                const now = new Date().toLocaleTimeString();
                recordsHistory.labels.push(now);
                recordsHistory.extracted.push(data.records_extracted);
                recordsHistory.loaded.push(data.records_loaded);
                recordsHistory.failed.push(data.records_failed);
                
                if (recordsHistory.labels.length > maxDataPoints) {
                    recordsHistory.labels.shift();
                    recordsHistory.extracted.shift();
                    recordsHistory.loaded.shift();
                    recordsHistory.failed.shift();
                }
                
                recordsChart.update();
                
                durationsChart.data.datasets[0].data = [
                    data.extraction_avg_duration_ms,
                    data.transformation_avg_duration_ms,
                    data.validation_avg_duration_ms,
                    data.load_avg_duration_ms
                ];
                durationsChart.update();
                
                document.getElementById('lastUpdated').textContent = new Date().toLocaleString();
                document.getElementById('connectionStatus').textContent = 'Connected';
                document.getElementById('statusDot').className = 'status-dot connected';
                
            } catch (error) {
                console.error('Failed to fetch metrics:', error);
                document.getElementById('connectionStatus').textContent = 'Disconnected';
                document.getElementById('statusDot').className = 'status-dot disconnected';
            }
        }

        async function fetchPipelineRuns() {
            try {
                let runs = [];
                
                const metricsRes = await fetch('/api/metrics/runs');
                const metricsRuns = await metricsRes.json();
                
                if (metricsRuns && metricsRuns.length > 0) {
                    runs = metricsRuns;
                }
                
                const tbody = document.getElementById('runsTableBody');
                
                if (!runs || runs.length === 0) {
                    tbody.innerHTML = '<tr><td colspan="7" class="empty-state"><div class="empty-state-icon">📭</div><div>No pipeline runs recorded yet</div><div style="font-size: 0.75rem; margin-top: 0.5rem;">Run pipeline in production mode to see history</div></td></tr>';
                    return;
                }
                
                tbody.innerHTML = runs.map(run => {
                    const statusClass = run.status === 'completed' ? 'success' : run.status === 'failed' ? 'failed' : 'running';
                    const statusIcon = run.status === 'completed' ? '✓' : run.status === 'failed' ? '✗' : '●';
                    const runIdShort = run.run_id.length > 25 ? run.run_id.substring(0, 25) + '...' : run.run_id;
                    return '<tr>' +
                        '<td class="run-id" title="' + run.run_id + '">' + runIdShort + '</td>' +
                        '<td>' + new Date(run.started_at).toLocaleString() + '</td>' +
                        '<td>' + formatDuration(run.duration_ms) + '</td>' +
                        '<td>' + formatNumber(run.records_extracted) + '</td>' +
                        '<td>' + formatNumber(run.records_loaded) + '</td>' +
                        '<td>' + formatNumber(run.records_failed) + '</td>' +
                        '<td><span class="status-pill ' + statusClass + '">' + statusIcon + ' ' + run.status + '</span></td>' +
                    '</tr>';
                }).join('');
            } catch (error) {
                console.error('Failed to fetch pipeline runs:', error);
            }
        }

        fetchMetrics();
        setInterval(fetchMetrics, 2000);
    </script>
</body>
</html>`

func main() {
	port := flag.Int("port", defaultPort, "dashboard server port")
	metricsURL := flag.String("metrics-url", "", "external metrics endpoint URL (e.g., http://localhost:9090/metrics)")
	dbConnStr := flag.String("db", "", "PostgreSQL connection string for metrics history")
	flag.Parse()

	server := NewDashboardServer(*port)

	if *metricsURL != "" {
		server.externalMetricsURL = *metricsURL
		fmt.Printf("📡 Proxying metrics from: %s\n", *metricsURL)
	}

	if *dbConnStr != "" {
		store, err := metrics.NewPostgresMetricsStore(*dbConnStr)
		if err != nil {
			log.Printf("⚠️  Warning: Could not connect to metrics database: %v", err)
		} else {
			server.metricsStore = store
			fmt.Println("💾 Connected to metrics database for history")
		}

		db, err := sql.Open("postgres", *dbConnStr)
		if err != nil {
			log.Printf("⚠️  Warning: Could not connect to checkpoint database: %v", err)
		} else if err := db.Ping(); err != nil {
			log.Printf("⚠️  Warning: Could not ping checkpoint database: %v", err)
		} else {
			server.db = db
			fmt.Println("📋 Connected to checkpoint database")
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		fmt.Println("\n🛑 Shutting down dashboard server...")
		ctx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
		defer cancel()
		if err := server.Stop(ctx); err != nil {
			log.Printf("Error during shutdown: %v", err)
		}
		os.Exit(0)
	}()

	if err := server.Start(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Dashboard server error: %v", err)
	}
}
