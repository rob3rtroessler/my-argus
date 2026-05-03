# my-argus-app/backend/config.py
"""Application configuration via environment variables."""
import os
from pathlib import Path
from pydantic_settings import BaseSettings

# Find the .env file relative to this config file
_env_file = Path(__file__).parent.parent / ".env"


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # PostgreSQL connection
    db_host: str = "localhost"
    db_port: int = 5432
    db_name: str = "argus"
    db_user: str = "argus"
    db_password: str = "argus_dev_password"
    
    # OpenAI
    openai_api_key: str = ""
    
    # Claude/Anthropic
    claude_api_key: str = ""
    
    # Performance limits
    DEFAULT_LIMIT: int = 1000
    MAX_ROWS: int = 50_000
    QUERY_TIMEOUT_SEC: int = 120
    
    @property
    def database_url(self) -> str:
        """Construct PostgreSQL connection URL."""
        return f"postgresql://{self.db_user}:{self.db_password}@{self.db_host}:{self.db_port}/{self.db_name}"
    
    @property
    def async_database_url(self) -> str:
        """Construct async PostgreSQL connection URL (for asyncpg)."""
        return f"postgresql+asyncpg://{self.db_user}:{self.db_password}@{self.db_host}:{self.db_port}/{self.db_name}"
    
    class Config:
        env_file = str(_env_file) if _env_file.exists() else ".env"
        case_sensitive = False
        extra = "allow"  # Allow extra env vars


settings = Settings()
