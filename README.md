# Metadata-Driven ETL Orchestration Framework

A complete, production-ready, metadata-driven ETL orchestration framework inspired by Azure Data Factory. The framework reads source and target mappings from database configuration, performs topological execution dependency sorting, runs incremental and full data loads, handles failures, maintains watermarks, and writes execution audit trails.

---

## Architecture

The diagram below outlines the runtime execution flow:

```mermaid
graph TD
    subgraph Metadata DB
        EC[etl_control]
        AL[etl_audit_log]
        WM[etl_watermarks]
    end

    subgraph Sources
        CSV[CSV File]
        MAPI[Mock API]
        DB_SRC[Postgres Source Table]
    end

    subgraph Destination
        CSV_T[csv_target]
        API_T[api_target]
        DB_T[products_target]
    end

    subgraph Orchestrator Engine
        M[main.py] -->|1. Reads active metadata| EC
        M -->|2. Builds dependency graph & validates cycles| DG[DependencyGraph]
        M -->|3. Sorts pipelines & executes in order| PE[PipelineExecutor]
        PE -->|4a. Extract CSV| CSV_C[CSVConnector]
        PE -->|4b. Extract API| API_C[APIConnector]
        PE -->|4c. Extract DB| DB_C[DBConnector]
        CSV_C --> CSV
        API_C --> MAPI
        DB_C --> DB_SRC
        PE -->|5. Transform: Rename Columns| PE
        PE -->|6. Load to Postgres Target| PL[PostgresLoader]
        PL --> Destination
        PE -->|7. Update Watermark| WM_S[WatermarkService]
        WM_S --> WM
        PE -->|8. Audit Log run status| AU_S[AuditService]
        AU_S --> AL
    end
```

---

## Features

1. **Fully Metadata-Driven**: Pipelines are completely defined in the `etl_control` table. No pipeline execution details are hardcoded in the script.
2. **DAG Orchestration**: Uses `networkx` to build a dependency graph of all active pipelines, detects cycles to prevent execution deadlocks, sorts the steps topologically, and executes downstream pipelines only when their upstream dependencies succeed.
3. **Robust Watermark Tracking**: Implements high watermark logic for incremental loads. Only rows newer than the last recorded watermark value are loaded, and the watermark automatically advances to the maximum timestamp of the imported rows.
4. **Column Transformation**: Supports column renaming dynamically using the `rename_columns` configuration key in `source_options`.
5. **Auditing**: Log run times, statuses (`SUCCESS`, `FAILED`, `SKIPPED`), row counts, and detailed error messages into the `etl_audit_log` table.
6. **Containerized Execution**: Exposes the API endpoints (`/health` and `/trigger`) so services can run healthchecks and execution can be scheduled.

---

## Setup & Running

### Requirements
* Docker & Docker Compose
* Python 3.12+ (if running tests or scripts locally)

### 1. Configure Environment
Copy the sample environment variables:
```bash
cp .env.example .env
```

### 2. Start Services
Build and launch the containers:
```bash
docker compose up --build
```
This starts:
1. **db**: PostgreSQL 16 on port `5432`. It automatically mounts `./seeds` to run schemas and seed values.
2. **mock-api**: FastAPI server on port `8080` providing mock data for incremental testing.
3. **orchestrator**: FastAPI server on port `8000` which runs an execution trigger sync on startup and keeps running.

---

## Testing

Install the dependencies locally and run the pytest suite:
```bash
pip install -r orchestrator/requirements.txt
pytest -v
```

### Test Suite Overview:
* `test_dag.py`: Verifies topological sort order on linear dependencies.
* `test_cycle_detection.py`: Verifies that cyclic dependencies raise a `CycleDetectedError`.
* `test_csv_pipeline.py`: Verifies extracting, renaming, and loading from the CSV file.
* `test_api_pipeline.py`: Verifies REST API extraction.
* `test_db_pipeline.py`: Verifies copying between database tables.
* `test_full_load.py`: Runs a FULL load twice and verifies it truncates the destination table (row count remains 10).
* `test_incremental_load.py`: Performs an initial load, saves the watermark, appends new mock records, runs again, and verifies only the new records are ingested.
* `test_audit_logging.py`: Asserts that `SUCCESS` and `FAILED` states are logged with accurate row counts.
* `test_watermarks.py`: Asserts watermark persistence works.

---

## Execution Screenshots (Placeholders)

*Run output logs:*
![Logs Placeholder](/artifacts/screenshots/run_logs.png)

*Database audit logs:*
![DB Logs Placeholder](/artifacts/screenshots/db_logs.png)
