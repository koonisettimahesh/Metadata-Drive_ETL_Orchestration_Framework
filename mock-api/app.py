from fastapi import FastAPI, Query
from pydantic import BaseModel
from typing import List, Optional
import dateutil.parser
import logging

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("mock-api")

app = FastAPI(title="Mock API Service")

class Record(BaseModel):
    id: int
    name: str
    last_modified: str

# In-memory mock database starting with the required initial sample record
mock_db = [
    {
        "id": 1,
        "name": "John",
        "last_modified": "2026-01-01T10:00:00Z"
    }
]

@app.get("/health")
def health():
    return {"status": "healthy"}

@app.get("/data", response_model=List[Record])
def get_data(since: Optional[str] = Query(None)):
    logger.info(f"Received GET /data with since={since}")
    if not since:
        return mock_db
        
    try:
        since_dt = dateutil.parser.isoparse(since)
    except Exception as e:
        logger.warning(f"Error parsing date '{since}': {e}. Returning all records.")
        return mock_db
        
    filtered = []
    for rec in mock_db:
        try:
            rec_dt = dateutil.parser.isoparse(rec["last_modified"])
            if rec_dt > since_dt:
                filtered.append(rec)
        except Exception as e:
            logger.warning(f"Error parsing record timestamp '{rec['last_modified']}': {e}")
            pass
            
    logger.info(f"Returning {len(filtered)} filtered records")
    return filtered

@app.post("/data", response_model=Record)
def add_data(record: Record):
    logger.info(f"Received POST /data with body: {record}")
    data_dict = record.model_dump()
    # Ensure no duplicates for simple test stability
    for idx, item in enumerate(mock_db):
        if item["id"] == data_dict["id"]:
            mock_db[idx] = data_dict
            return record
            
    mock_db.append(data_dict)
    return record
