import pandas as pd
from sqlalchemy import Engine, text
import logging

logger = logging.getLogger(__name__)

class PostgresLoader:
    def __init__(self, engine: Engine):
        self.engine = engine
        
    def load(self, df: pd.DataFrame, table_name: str, load_type: str) -> int:
        if df.empty:
            logger.info(f"DataFrame is empty. No rows loaded into target table '{table_name}'.")
            return 0
            
        load_type_lower = load_type.lower()
        
        with self.engine.begin() as conn:
            if load_type_lower == "full":
                logger.info(f"Performing FULL load. Truncating target table '{table_name}'...")
                conn.execute(text(f"TRUNCATE TABLE {table_name}"))
            elif load_type_lower == "incremental":
                logger.info(f"Performing INCREMENTAL load. Appending records to target table '{table_name}'...")
            else:
                raise ValueError(f"Unsupported load type: {load_type}")
            
            # Use pandas to_sql to perform bulk insert. 
            # We use if_exists='append' to retain schemas, constraints, and data types of target tables.
            df.to_sql(
                name=table_name,
                con=conn,
                if_exists="append",
                index=False
            )
            
        logger.info(f"Successfully loaded {len(df)} rows into target table '{table_name}'")
        return len(df)
