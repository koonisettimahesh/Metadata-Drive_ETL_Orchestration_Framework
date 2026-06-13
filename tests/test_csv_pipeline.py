from sqlalchemy import text
from orchestrator.services.pipeline_executor import PipelineExecutor
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.db.database import ETLControl

def test_csv_pipeline_execution(db_engine, db_session):
    # Fetch CSV pipeline metadata
    pipeline_metadata = db_session.query(ETLControl).filter(
        ETLControl.pipeline_name == "csv-pipeline"
    ).first()
    
    assert pipeline_metadata is not None
    
    # Clean target table
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE csv_target"))
        
    audit_service = AuditService(lambda: db_session)
    watermark_service = WatermarkService(lambda: db_session)
    executor = PipelineExecutor(db_engine, audit_service, watermark_service)
    
    pipeline_dict = {
        "pipeline_name": pipeline_metadata.pipeline_name,
        "source_type": pipeline_metadata.source_type,
        "source_options": pipeline_metadata.source_options,
        "destination_table": pipeline_metadata.destination_table,
        "load_type": pipeline_metadata.load_type,
        "incremental_key": pipeline_metadata.incremental_key,
    }
    
    # Run pipeline
    success = executor.execute(pipeline_dict)
    assert success is True
    
    # Verify records loaded (should match rows in data/source_data.csv, which is 5)
    with db_engine.connect() as conn:
        res = conn.execute(text("SELECT COUNT(*) FROM csv_target"))
        count = res.scalar()
        assert count == 5
        
        # Verify renaming transformation occurred: "name" renamed to "product_name"
        res_cols = conn.execute(text("SELECT * FROM csv_target LIMIT 1"))
        cols = list(res_cols.keys())
        assert "product_name" in cols
        assert "name" not in cols
