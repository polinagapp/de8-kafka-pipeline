CREATE TABLE IF NOT EXISTS orders_raw (
    order_id UUID PRIMARY KEY,
    event_ts TIMESTAMPTZ NOT NULL,
    customer_id INT NOT NULL,
    items JSONB NOT NULL,
    total NUMERIC(12,2) NOT NULL,
    city TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders_late (
    order_id UUID PRIMARY KEY,
    event_ts TIMESTAMPTZ NOT NULL,
    total NUMERIC(12,2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agg_orders_1m (
    window_start TIMESTAMPTZ PRIMARY KEY,
    order_count INT NOT NULL DEFAULT 0,
    revenue NUMERIC(14,2) NOT NULL DEFAULT 0,
    avg_order_value NUMERIC(12,2) NOT NULL DEFAULT 0,
    top3_products JSONB
);

CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id INT PRIMARY KEY DEFAULT 1,
    processed_total BIGINT NOT NULL DEFAULT 0,
    duplicates_total BIGINT NOT NULL DEFAULT 0,
    dlq_total BIGINT NOT NULL DEFAULT 0,
    late_total BIGINT NOT NULL DEFAULT 0
);
INSERT INTO pipeline_metrics (id) VALUES (1) ON CONFLICT (id) DO NOTHING;