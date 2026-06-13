from sqlalchemy import text
from orchestrator.services.pipeline_executor import PipelineExecutor
from orchestrator.services.audit_service import AuditService
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.db.database import ETLControl, ETLAuditLog

def test_audit_logging(db_engine, db_session):
    # 1. Clear audit logs
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE etl_audit_log"))
        
    audit_service = AuditService(lambda: db_session)
    watermark_service = WatermarkService(lambda: db_session)
    executor = PipelineExecutor(db_engine, audit_service, watermark_service)
    
    # Run a successful pipeline
    success_meta = db_session.query(ETLControl).filter(ETLControl.pipeline_name == "db-pipeline").first()
    assert success_meta is not None
    
    success_dict = {
        "pipeline_name": success_meta.pipeline_name,
        "source_type": success_meta.source_type,
        "source_options": success_meta.source_options,
        "destination_table": success_meta.destination_table,
        "load_type": success_meta.load_type,
        "incremental_key": success_meta.incremental_key,
    }
    success = executor.execute(success_dict)
    assert success is True
    
    # Run a failed pipeline
    fail_meta = db_session.query(ETLControl).filter(ETLControl.pipeline_name == "failure-pipeline").first()
    assert fail_meta is not None
    
    fail_dict = {
        "pipeline_name": fail_meta.pipeline_name,
        "source_type": fail_meta.source_type,
        "source_options": fail_meta.source_options,
        "destination_table": fail_meta.destination_table,
        "load_type": fail_meta.load_type,
        "incremental_key": fail_meta.incremental_key,
    }
    success = executor.execute(fail_dict)
    assert success is False
    
    # Verify in DB
    db_session.expire_all()
    
    success_log = db_session.query(ETLAuditLog).filter(
        ETLAuditLog.pipeline_name == "db-pipeline",
        ETLAuditLog.status == "SUCCESS"
    ).first()
    assert success_log is not None
    assert success_log.rows_written == 10
    assert success_log.duration_ms >= 0
    assert success_log.start_time is not None
    assert success_log.end_time is not None
    
    failed_log = db_session.query(ETLAuditLog).filter(
        ETLAuditLog.pipeline_name == "failure-pipeline",
        ETLAuditLog.status == "FAILED"
    ).first()
    assert failed_log is not None
    assert failed_log.error_message is not None
    assert "File not found" in failed_log.error_message or "nonexistent.csv" in failed_log.error_message
