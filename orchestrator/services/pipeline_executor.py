import time
import pandas as pd
from typing import Dict, Any, Optional
import logging
from orchestrator.connectors.csv_connector import CSVConnector
from orchestrator.connectors.api_connector import APIConnector
from orchestrator.connectors.db_connector import DBConnector
from orchestrator.loaders.postgres_loader import PostgresLoader
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService

logger = logging.getLogger(__name__)

class PipelineExecutor:
    def __init__(
        self,
        engine,
        audit_service: AuditService,
        watermark_service: WatermarkService
    ):
        self.engine = engine
        self.audit_service = audit_service
        self.watermark_service = watermark_service
        self.csv_connector = CSVConnector()
        self.api_connector = APIConnector()
        self.db_connector = DBConnector(engine)
        self.loader = PostgresLoader(engine)
        
    def execute(self, pipeline: Dict[str, Any]) -> bool:
        pipeline_name = pipeline["pipeline_name"]
        source_type = pipeline["source_type"].lower()
        source_options = pipeline.get("source_options") or {}
        destination_table = pipeline["destination_table"]
        load_type = pipeline["load_type"].lower()
        incremental_key = pipeline.get("incremental_key")
        
        logger.info(f"--- Starting execution of pipeline: {pipeline_name} ---")
        run_id = self.audit_service.start_audit(pipeline_name)
        start_time = time.time()
        
        rows_read = 0
        rows_written = 0
        
        try:
            # 1. Retrieve current watermark if incremental
            watermark_val = None
            if load_type == "incremental" and incremental_key:
                watermark_val = self.watermark_service.get_watermark(pipeline_name)
            
            # 2. Extract Phase
            logger.info(f"Extracting from source type '{source_type}'...")
            if source_type == "csv":
                df = self.csv_connector.extract(source_options)
            elif source_type == "api":
                df = self.api_connector.extract(source_options, watermark_value=watermark_val)
            elif source_type == "db":
                df = self.db_connector.extract(source_options, watermark_value=watermark_val, incremental_key=incremental_key)
            else:
                raise ValueError(f"Unsupported source type: '{source_type}'")
                
            rows_read = len(df)
            logger.info(f"Extracted {rows_read} rows.")
            
            if rows_read > 0:
                # 3. Transform Phase (Column Renaming)
                rename_cols = source_options.get("rename_columns")
                if rename_cols:
                    logger.info(f"Applying column rename mappings: {rename_cols}")
                    df = df.rename(columns=rename_cols)
                    logger.info(f"Columns after renaming: {df.columns.tolist()}")
                
                # 4. Load Phase
                logger.info(f"Loading data into destination table '{destination_table}'...")
                rows_written = self.loader.load(df, destination_table, load_type)
                logger.info(f"Loaded {rows_written} rows.")
                
                # 5. Watermark Update (for incremental loads)
                if load_type == "incremental" and incremental_key:
                    # Identify if incremental key was renamed in the transform phase
                    actual_key = rename_cols.get(incremental_key, incremental_key) if rename_cols else incremental_key
                    if actual_key in df.columns:
                        max_val = df[actual_key].max()
                        if pd.notna(max_val):
                            watermark_str = str(max_val)
                            self.watermark_service.update_watermark(pipeline_name, watermark_str)
                    else:
                        logger.warning(f"Incremental key '{actual_key}' not found in dataframe columns {df.columns.tolist()}. Skipping watermark update.")
            else:
                logger.info("No records extracted. Skipping transform, load, and watermark updates.")
                
            duration_ms = int((time.time() - start_time) * 1000)
            self.audit_service.end_audit(
                run_id=run_id,
                status="SUCCESS",
                rows_read=rows_read,
                rows_written=rows_written,
                duration_ms=duration_ms
            )
            logger.info(f"Pipeline '{pipeline_name}' completed successfully in {duration_ms} ms.")
            return True
            
        except Exception as e:
            duration_ms = int((time.time() - start_time) * 1000)
            error_msg = str(e)
            logger.error(f"Pipeline '{pipeline_name}' failed during execution: {error_msg}")
            self.audit_service.end_audit(
                run_id=run_id,
                status="FAILED",
                rows_read=rows_read,
                rows_written=rows_written,
                duration_ms=duration_ms,
                error_message=error_msg
            )
            return False
