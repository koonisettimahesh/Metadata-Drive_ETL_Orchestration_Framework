from datetime import datetime, timezone
from sqlalchemy.orm import Session
from typing import Optional
from orchestrator.db.database import ETLAuditLog
import logging

logger = logging.getLogger(__name__)

class AuditService:
    def __init__(self, session_factory):
        self.session_factory = session_factory
        
    def start_audit(self, pipeline_name: str) -> int:
        session: Session = self.session_factory()
        try:
            audit = ETLAuditLog(
                pipeline_name=pipeline_name,
                start_time=datetime.now(timezone.utc),
                status="RUNNING"
            )
            session.add(audit)
            session.commit()
            logger.info(f"Started audit log run_id={audit.run_id} for pipeline: {pipeline_name}")
            return audit.run_id
        except Exception as e:
            logger.error(f"Failed to start audit log for pipeline {pipeline_name}: {e}")
            raise e
        finally:
            session.close()
            
    def end_audit(
        self, 
        run_id: int, 
        status: str, 
        rows_read: int, 
        rows_written: int, 
        duration_ms: int, 
        error_message: Optional[str] = None
    ):
        session: Session = self.session_factory()
        try:
            audit = session.query(ETLAuditLog).filter(ETLAuditLog.run_id == run_id).first()
            if audit:
                audit.status = status
                audit.end_time = datetime.now(timezone.utc)
                audit.duration_ms = duration_ms
                audit.rows_read = rows_read
                audit.rows_written = rows_written
                audit.error_message = error_message
                session.commit()
                logger.info(f"Updated audit log run_id={run_id} to status={status}")
            else:
                logger.warning(f"Could not find audit log entry with run_id={run_id}")
        except Exception as e:
            logger.error(f"Failed to update audit log for run_id {run_id}: {e}")
            session.rollback()
        finally:
            session.close()
