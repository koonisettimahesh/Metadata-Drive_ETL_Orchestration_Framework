import os
import pandas as pd
import requests
from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

class APIConnector:
    def extract(self, options: Dict[str, Any], watermark_value: Optional[str] = None) -> pd.DataFrame:
        url = options.get("url")
        if not url:
            raise ValueError("API connector requires 'url' in options")
        
        # Robust URL resolution for running outside docker (e.g., local pytest)
        if "mock-api" in url and os.getenv("DB_HOST", "localhost") == "localhost":
            logger.info(f"Resolving 'mock-api' hostname to 'localhost' for local host execution.")
            url = url.replace("mock-api", "localhost")
            
        params = {}
        if watermark_value:
            params["since"] = watermark_value
            logger.info(f"API Connector: Extracting data since watermark '{watermark_value}'")
            
        logger.info(f"Sending request to API URL: {url} with params: {params}")
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        
        data = response.json()
        if not data:
            logger.info("API returned no data.")
            return pd.DataFrame()
            
        return pd.DataFrame(data)
