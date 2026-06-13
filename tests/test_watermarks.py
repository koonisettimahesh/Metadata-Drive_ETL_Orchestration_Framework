from sqlalchemy import text
from orchestrator.services.watermark_service import WatermarkService
from orchestrator.db.database import ETLWatermark

def test_watermark_persistence(db_engine, db_session):
    # Clear watermarks
    with db_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE etl_watermarks"))
        
    watermark_service = WatermarkService(lambda: db_session)
    
    # Verify no watermark exists initially
    assert watermark_service.get_watermark("test-pipeline") is None
    
    # Save watermark
    watermark_service.update_watermark("test-pipeline", "2026-06-13T10:00:00Z")
    
    # Verify watermark saved
    assert watermark_service.get_watermark("test-pipeline") == "2026-06-13T10:00:00Z"
    
    # Update watermark
    watermark_service.update_watermark("test-pipeline", "2026-06-13T11:00:00Z")
    
    # Verify watermark updated
    db_session.expire_all()
    assert watermark_service.get_watermark("test-pipeline") == "2026-06-13T11:00:00Z"
