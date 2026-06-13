-- Seed source_products with 10 records
INSERT INTO source_products (name, price, last_modified) VALUES
('Product 1', 10.99, '2026-01-01 08:00:00+00'),
('Product 2', 20.49, '2026-01-02 09:30:00+00'),
('Product 3', 15.00, '2026-01-03 10:15:00+00'),
('Product 4', 7.99,  '2026-01-04 11:00:00+00'),
('Product 5', 50.00, '2026-01-05 12:45:00+00'),
('Product 6', 5.49,  '2026-01-06 14:00:00+00'),
('Product 7', 100.00,'2026-01-07 15:30:00+00'),
('Product 8', 12.50, '2026-01-08 16:15:00+00'),
('Product 9', 24.99, '2026-01-09 17:00:00+00'),
('Product 10', 9.99, '2026-01-10 18:30:00+00')
ON CONFLICT DO NOTHING;

-- Seed pipelines metadata into etl_control
INSERT INTO etl_control (pipeline_name, source_type, source_options, destination_table, load_type, incremental_key, dependencies, is_active) VALUES
-- CSV Pipeline
('csv-pipeline', 'csv', '{"path": "/data/source_data.csv", "rename_columns": {"name": "product_name"}}'::jsonb, 'csv_target', 'full', NULL, ARRAY[]::text[], TRUE),

-- API Pipeline
('api-pipeline', 'api', '{"url": "http://mock-api:8080/data"}'::jsonb, 'api_target', 'incremental', 'last_modified', ARRAY[]::text[], TRUE),

-- DB Pipeline
('db-pipeline', 'db', '{"table": "source_products", "rename_columns": {"name": "product_name"}}'::jsonb, 'products_target', 'full', NULL, ARRAY[]::text[], TRUE),

-- Dependency Pipelines
('pipeline-A', 'db', '{"table": "source_products", "rename_columns": {"name": "product_name"}}'::jsonb, 'products_target_a', 'full', NULL, ARRAY[]::text[], TRUE),
('pipeline-B', 'db', '{"table": "source_products", "rename_columns": {"name": "product_name"}}'::jsonb, 'products_target_b', 'full', NULL, ARRAY['pipeline-A']::text[], TRUE),

-- Failure Pipeline
('failure-pipeline', 'csv', '{"path": "/data/nonexistent.csv"}'::jsonb, 'csv_target', 'full', NULL, ARRAY[]::text[], TRUE),

-- Cycle Detection Pipelines
('cycle-A', 'db', '{"table": "source_products"}'::jsonb, 'products_target', 'full', NULL, ARRAY['cycle-B']::text[], TRUE),
('cycle-B', 'db', '{"table": "source_products"}'::jsonb, 'products_target', 'full', NULL, ARRAY['cycle-A']::text[], TRUE)
ON CONFLICT (pipeline_name) DO UPDATE SET
    source_type = EXCLUDED.source_type,
    source_options = EXCLUDED.source_options,
    destination_table = EXCLUDED.destination_table,
    load_type = EXCLUDED.load_type,
    incremental_key = EXCLUDED.incremental_key,
    dependencies = EXCLUDED.dependencies,
    is_active = EXCLUDED.is_active;
