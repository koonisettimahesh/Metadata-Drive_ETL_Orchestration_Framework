-- Schema definition for ETL Control & Logs
CREATE TABLE IF NOT EXISTS etl_control (
    pipeline_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR UNIQUE NOT NULL,
    source_type VARCHAR NOT NULL,
    source_options JSONB NOT NULL,
    destination_table VARCHAR NOT NULL,
    load_type VARCHAR NOT NULL,
    incremental_key VARCHAR,
    dependencies TEXT[],
    is_active BOOLEAN DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS etl_audit_log (
    run_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ,
    duration_ms INTEGER,
    status VARCHAR NOT NULL,
    rows_read INTEGER,
    rows_written INTEGER,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS etl_watermarks (
    pipeline_name VARCHAR PRIMARY KEY,
    watermark_value VARCHAR NOT NULL
);

-- Source Tables
CREATE TABLE IF NOT EXISTS source_products (
    id SERIAL PRIMARY KEY,
    name VARCHAR NOT NULL,
    price NUMERIC(10, 2) NOT NULL,
    last_modified TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- Destination Tables
CREATE TABLE IF NOT EXISTS csv_target (
    id INTEGER,
    product_name VARCHAR,
    price NUMERIC(10, 2),
    last_modified TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS api_target (
    id INTEGER,
    name VARCHAR,
    last_modified TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS products_target (
    id INTEGER,
    product_name VARCHAR,
    price NUMERIC(10, 2),
    last_modified TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS products_target_a (
    id INTEGER,
    product_name VARCHAR,
    price NUMERIC(10, 2),
    last_modified TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS products_target_b (
    id INTEGER,
    product_name VARCHAR,
    price NUMERIC(10, 2),
    last_modified TIMESTAMPTZ
);
