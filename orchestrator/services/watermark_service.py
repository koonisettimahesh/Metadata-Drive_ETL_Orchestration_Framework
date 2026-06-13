from sqlalchemy.orm import Session
from typing import Optional
from orchestrator.db.database import ETLWatermark
import logging

logger = logging.getLogger(__name__)

class WatermarkService:
    def __init__(self, session_factory):
        self.session_factory = session_factory
        
    def get_watermark(self, pipeline_name: str) -> Optional[str]:
        session: Session = self.session_factory()
        try:
            watermark = session.query(ETLWatermark).filter(ETLWatermark.pipeline_name == pipeline_name).first()
            val = watermark.watermark_value if watermark else None
            logger.info(f"Retrieved watermark for pipeline '{pipeline_name}': {val}")
            return val
        except Exception as e:
            logger.error(f"Error fetching watermark for pipeline {pipeline_name}: {e}")
            return None
        finally:
            session.close()
            
    def update_watermark(self, pipeline_name: str, watermark_value: str):
        session: Session = self.session_factory()
        try:
            watermark = session.query(ETLWatermark).filter(ETLWatermark.pipeline_name == pipeline_name).first()
            if watermark:
                logger.info(f"Updating watermark for pipeline '{pipeline_name}' to: '{watermark_value}'")
                watermark.watermark_value = watermark_value
            else:
                logger.info(f"Creating new watermark entry for pipeline '{pipeline_name}' set to: '{watermark_value}'")
                watermark = ETLWatermark(
                    pipeline_name=pipeline_name,
                    watermark_value=watermark_value
                )
                session.add(watermark)
            session.commit()
        except Exception as e:
            logger.error(f"Failed to update watermark for pipeline {pipeline_name}: {e}")
            session.rollback()
            raise e
        finally:
            session.close()
