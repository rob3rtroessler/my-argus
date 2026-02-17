# my-argus-app/backend/config.py
"""Application configuration via environment variables."""
import os
from pathlib import Path
from pydantic_settings import BaseSettings

# Find the .env file relative to this config file
_env_file = Path(__file__).parent.parent / ".env"


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # Databricks connection
    databricks_host: str = ""
    databricks_http_path: str = ""
    databricks_token: str = ""  # Local dev only (use PAT)
    
    # OpenAI
    openai_api_key: str = ""
    
    # Claude/Anthropic
    claude_api_key: str = ""
    
    # Performance limits
    DEFAULT_LIMIT: int = 1000
    MAX_ROWS: int = 50_000
    QUERY_TIMEOUT_SEC: int = 30
    
    class Config:
        env_file = str(_env_file) if _env_file.exists() else ".env"
        case_sensitive = False
        extra = "allow"  # Allow extra env vars


settings = Settings()
