# argus-app/backend/config.py
import os
from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    # Databricks connection
    databricks_host: str = ""
    databricks_http_path: str = ""
    databricks_token: str = ""  # Local dev only
    
    # Performance limits
    DEFAULT_LIMIT: int = 1000
    MAX_ROWS: int = 200_000
    QUERY_TIMEOUT_SEC: int = 30
    
    class Config:
        env_file = ".env"
        case_sensitive = False
        extra = "allow"  # Allow extra env vars

settings = Settings()

