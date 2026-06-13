from sqlalchemy import text
from orchestrator.services.pipeline_executor import PipelineExecutor
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.db.database import ETLControl

def test_full_load_twice(db_engine, db_session):
    pipeline_metadata = db_session.query(ETLControl).filter(
        ETLControl.pipeline_name == "db-pipeline"
    ).first()
    
    assert pipeline_metadata is not None
    
    # Clean target
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE products_target"))
        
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
    
    # Run once
    success = executor.execute(pipeline_dict)
    assert success is True
    
    with db_engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM products_target")).scalar() == 10
        
    # Run twice
    success = executor.execute(pipeline_dict)
    assert success is True
    
    # Row count should remain 10, not double to 20
    with db_engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM products_target")).scalar() == 10
        
    # Check that another full load on dependency pipelines also behaves correctly
    pipeline_a_meta = db_session.query(ETLControl).filter(ETLControl.pipeline_name == "pipeline-A").first()
    pipeline_a_dict = {
        "pipeline_name": pipeline_a_meta.pipeline_name,
        "source_type": pipeline_a_meta.source_type,
        "source_options": pipeline_a_meta.source_options,
        "destination_table": pipeline_a_meta.destination_table,
        "load_type": pipeline_a_meta.load_type,
        "incremental_key": pipeline_a_meta.incremental_key,
    }
    
    # Verify pipeline-A full load twice
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE products_target_a"))
    success = executor.execute(pipeline_a_dict)
    assert success is True
    success = executor.execute(pipeline_a_dict)
    assert success is True
    with db_engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM products_target_a")).scalar() == 10
