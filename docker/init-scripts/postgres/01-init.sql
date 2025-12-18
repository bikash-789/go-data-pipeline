CREATE SCHEMA IF NOT EXISTS raw_data;

CREATE TABLE IF NOT EXISTS raw_data.raw_orders (
    id SERIAL,
    invoice_no VARCHAR(20) NOT NULL,
    stock_code VARCHAR(20) NOT NULL,
    description TEXT,
    quantity INTEGER NOT NULL,
    invoice_date TIMESTAMP NOT NULL,
    unit_price DECIMAL(10, 2) NOT NULL,
    customer_id VARCHAR(20),
    country VARCHAR(100),
    ingestion_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (invoice_no, stock_code, invoice_date)
);

CREATE INDEX IF NOT EXISTS idx_raw_orders_invoice_no ON raw_data.raw_orders(invoice_no);
CREATE INDEX IF NOT EXISTS idx_raw_orders_invoice_date ON raw_data.raw_orders(invoice_date);
CREATE INDEX IF NOT EXISTS idx_raw_orders_customer_id ON raw_data.raw_orders(customer_id);

CREATE TABLE IF NOT EXISTS raw_data.pipeline_checkpoints (
    run_id VARCHAR(100) PRIMARY KEY,
    idempotency_key VARCHAR(64) NOT NULL,
    state VARCHAR(20) NOT NULL,
    processed_records INTEGER DEFAULT 0,
    total_records INTEGER DEFAULT 0,
    last_processed_at TIMESTAMP,
    started_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,
    error_message TEXT,
    metadata JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_checkpoints_idempotency_key ON raw_data.pipeline_checkpoints(idempotency_key);
CREATE INDEX IF NOT EXISTS idx_checkpoints_state ON raw_data.pipeline_checkpoints(state);

CREATE TABLE IF NOT EXISTS raw_data.dead_letter_queue (
    id VARCHAR(100) PRIMARY KEY,
    run_id VARCHAR(100) NOT NULL,
    record_index INTEGER NOT NULL,
    original_data JSONB NOT NULL,
    failure_reason VARCHAR(50) NOT NULL,
    error_message TEXT,
    retry_count INTEGER DEFAULT 0,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_retry_at TIMESTAMP,
    metadata JSONB
);

CREATE INDEX IF NOT EXISTS idx_dlq_run_id ON raw_data.dead_letter_queue(run_id);
CREATE INDEX IF NOT EXISTS idx_dlq_failure_reason ON raw_data.dead_letter_queue(failure_reason);
CREATE INDEX IF NOT EXISTS idx_dlq_created_at ON raw_data.dead_letter_queue(created_at);
