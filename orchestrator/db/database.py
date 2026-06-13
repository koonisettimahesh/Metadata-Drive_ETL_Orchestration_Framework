import os
import time
from sqlalchemy import create_engine, Column, Integer, String, Boolean, DateTime, Text
from sqlalchemy.dialects.postgresql import JSONB, ARRAY
from sqlalchemy.orm import declarative_base, sessionmaker
import logging

logger = logging.getLogger(__name__)

Base = declarative_base()

class ETLControl(Base):
    __tablename__ = 'etl_control'
    
    pipeline_id = Column(Integer, primary_key=True, autoincrement=True)
    pipeline_name = Column(String, unique=True, nullable=False)
    source_type = Column(String, nullable=False)
    source_options = Column(JSONB, nullable=False)
    destination_table = Column(String, nullable=False)
    load_type = Column(String, nullable=False)
    incremental_key = Column(String, nullable=True)
    dependencies = Column(ARRAY(String), nullable=True)
    is_active = Column(Boolean, default=True)

class ETLAuditLog(Base):
    __tablename__ = 'etl_audit_log'
    
    run_id = Column(Integer, primary_key=True, autoincrement=True)
    pipeline_name = Column(String, nullable=False)
    start_time = Column(DateTime(timezone=True), nullable=False)
    end_time = Column(DateTime(timezone=True), nullable=True)
    duration_ms = Column(Integer, nullable=True)
    status = Column(String, nullable=False)
    rows_read = Column(Integer, nullable=True)
    rows_written = Column(Integer, nullable=True)
    error_message = Column(Text, nullable=True)

class ETLWatermark(Base):
    __tablename__ = 'etl_watermarks'
    
    pipeline_name = Column(String, primary_key=True)
    watermark_value = Column(String, nullable=False)

def get_db_url() -> str:
    user = os.getenv("DB_USER", "postgres")
    password = os.getenv("DB_PASSWORD", "postgres")
    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "postgres")
    return f"postgresql://{user}:{password}@{host}:{port}/{db_name}"

def get_engine(retries: int = 5, delay: int = 2):
    url = get_db_url()
    last_error = None
    for i in range(retries):
        try:
            engine = create_engine(url)
            # Test connection
            with engine.connect() as conn:
                pass
            logger.info("Successfully connected to the database.")
            return engine
        except Exception as e:
            last_error = e
            logger.warning(f"Database connection failed. Retrying in {delay}s... ({e})")
            time.sleep(delay)
    raise ConnectionError(f"Could not connect to database after {retries} retries: {last_error}")

SessionLocal = None

def init_db(engine):
    global SessionLocal
    SessionLocal = sessionmaker(bind=engine)
