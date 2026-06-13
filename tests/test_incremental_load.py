import requests
from sqlalchemy import text
from orchestrator.services.pipeline_executor import PipelineExecutor
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.db.database import ETLControl, ETLWatermark

def test_incremental_load(db_engine, db_session):
    pipeline_metadata = db_session.query(ETLControl).filter(
        ETLControl.pipeline_name == "api-pipeline"
    ).first()
    
    assert pipeline_metadata is not None
    
    # 1. Clean destination and watermarks
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE api_target"))
        conn.execute(text("TRUNCATE TABLE etl_watermarks"))
        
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
    
    # 2. Run initial load
    success = executor.execute(pipeline_dict)
    assert success is True
    
    # Verify initial load of 1 record
    with db_engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM api_target")).scalar() == 1
        
    # Verify watermark saved
    watermark = db_session.query(ETLWatermark).filter(
        ETLWatermark.pipeline_name == "api-pipeline"
    ).first()
    assert watermark is not None
    assert watermark.watermark_value == "2026-01-01T10:00:00Z"
    
    # 3. Add new record to mock api
    mock_api_url = "http://localhost:8080/data"
    response = requests.post(mock_api_url, json={
        "id": 2,
        "name": "Jane",
        "last_modified": "2026-01-02T15:00:00Z"
    }, timeout=5)
    assert response.status_code == 200
    
    # 4. Run pipeline again
    success = executor.execute(pipeline_dict)
    assert success is True
    
    # 5. Verify total count is 2 (only the new row was loaded)
    with db_engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM api_target")).scalar() == 2
        res = conn.execute(text("SELECT name FROM api_target WHERE id = 2"))
        assert res.scalar() == "Jane"
        
    # 6. Verify watermark updated
    db_session.expire_all()
    watermark = db_session.query(ETLWatermark).filter(
        ETLWatermark.pipeline_name == "api-pipeline"
    ).first()
    assert watermark.watermark_value == "2026-01-02T15:00:00Z"
