# my-argus-app/backend/config.py
"""Application configuration via environment variables."""
import os
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Databricks connection
    databricks_host: str = ""
    databricks_http_path: str = ""
    databricks_token: str = ""  # Local dev only (use PAT)
    
    # Performance limits
    DEFAULT_LIMIT: int = 1000
    MAX_ROWS: int = 50_000
    QUERY_TIMEOUT_SEC: int = 30
    
    class Config:
        env_file = ".env"
        case_sensitive = False
        extra = "allow"  # Allow extra env vars


settings = Settings()
