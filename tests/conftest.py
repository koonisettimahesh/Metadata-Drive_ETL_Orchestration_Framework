import os
import sys
from dotenv import load_dotenv
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

# Add orchestrator to python path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from orchestrator.db.database import get_db_url

# Load environment variables
load_dotenv()

@pytest.fixture(scope="session")
def db_engine():
    # When running on host, DB_HOST should be localhost
    # Ensure local environment overrides
    url = get_db_url()
    engine = create_engine(url)
    return engine

@pytest.fixture(scope="function")
def db_session(db_engine):
    Session = sessionmaker(bind=db_engine)
    session = Session()
    try:
        yield session
    finally:
        session.close()
