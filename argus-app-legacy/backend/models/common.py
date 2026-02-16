# argus-app/backend/models/common.py
from pydantic import BaseModel
from typing import Dict

class TimingInfo(BaseModel):
    query_ms: float = 0
    serialize_ms: float = 0
    total_ms: float = 0
    row_count: int = 0

class StandardEnvelope(BaseModel):
    """Base response model that all API responses inherit from."""
    mode: str
    timing: TimingInfo
    filters: Dict[str, object] = {}
    request_id: str = "unknown"

