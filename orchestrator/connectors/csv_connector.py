import os
import pandas as pd
from typing import Dict, Any
import logging

logger = logging.getLogger(__name__)

class CSVConnector:
    def extract(self, options: Dict[str, Any]) -> pd.DataFrame:
        path = options.get("path")
        if not path:
            raise ValueError("CSV connector requires 'path' in options")
        
        # Robust path resolution for running outside docker (e.g., local pytest)
        if not os.path.exists(path):
            if path.startswith("/data/"):
                alternative_path = os.path.join(".", path.lstrip("/"))
                logger.info(f"Path '{path}' not found. Attempting local host fallback path: '{alternative_path}'")
                if os.path.exists(alternative_path):
                    path = alternative_path
                    
        if not os.path.exists(path):
            raise FileNotFoundError(f"CSV file not found at: {path}")
            
        logger.info(f"Reading CSV file from: {path}")
        return pd.read_csv(path)
