import pandas as pd
from sqlalchemy import Engine, text
from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

class DBConnector:
    def __init__(self, engine: Engine):
        self.engine = engine
        
    def extract(self, options: Dict[str, Any], watermark_value: Optional[str] = None, incremental_key: Optional[str] = None) -> pd.DataFrame:
        table = options.get("table")
        if not table:
            raise ValueError("DB connector requires 'table' in options")
            
        # Select columns or all from table.
        # We parameterize watermark value safely. Table names cannot be parameters in SQL, 
        # so we construct the query safely string-wise (metadata table names are controlled).
        if watermark_value and incremental_key:
            logger.info(f"DB Connector: Extracting from '{table}' with watermark filtering on '{incremental_key}' > '{watermark_value}'")
            query = text(f"SELECT * FROM {table} WHERE {incremental_key} > :watermark")
            params = {"watermark": watermark_value}
        else:
            logger.info(f"DB Connector: Extracting all records from table '{table}'")
            query = text(f"SELECT * FROM {table}")
            params = {}
            
        with self.engine.connect() as conn:
            df = pd.read_sql(query, conn, params=params)
            
        logger.info(f"Successfully extracted {len(df)} rows from database table '{table}'")
        return df
