# argus-app/backend/models/em_patterns.py
"""
Pydantic models for EM Patterns API endpoints.
"""
from typing import Optional, List
from pydantic import BaseModel, Field

from backend.models.common import StandardEnvelope, TimingInfo


class EMPatternRow(BaseModel):
    """Single row from gold_em_aggs table."""
    billing_provider_name: Optional[str] = None
    em_category: Optional[str] = None
    em_subcategory: Optional[str] = None
    em_level: Optional[str] = None
    note_specialty_designation: Optional[str] = None
    username: Optional[str] = None
    procedure_code: Optional[str] = None
    flag_category_conflict: Optional[bool] = None
    flag_subcategory_conflict: Optional[bool] = None
    flag_level_conflict: Optional[bool] = None
    case_count_low: Optional[int] = None
    case_count_med: Optional[int] = None
    case_count_high: Optional[int] = None
    process_instance_guids: Optional[List[str]] = None
    diagnosis_codes: Optional[List[str]] = None


class EMPatternFilters(BaseModel):
    """Filters applied to the EM patterns query."""
    health_system: Optional[str] = None
    provider: Optional[str] = None
    limit: Optional[int] = None


class EMPatternResponse(StandardEnvelope):
    """Response envelope for /api/em/patterns."""
    mode: str = Field(..., description="Authentication mode (local or app)")
    filters: EMPatternFilters
    rows: List[dict]  # Keep as dict for now to match existing behavior
    timing: TimingInfo


class EMProviderRow(BaseModel):
    """Single row from hfhs_em_patterns_by_provider table."""
    billing_provider_name: Optional[str] = None
    txn_count: Optional[int] = None
    txn_low: Optional[int] = None
    txn_med: Optional[int] = None
    txn_high: Optional[int] = None
    avg_severity_txn: Optional[float] = None
    pct_low_txn: Optional[float] = None
    pct_med_txn: Optional[float] = None
    pct_high_txn: Optional[float] = None
    high_minus_low_txn: Optional[float] = None
    high_over_low_ratio_txn: Optional[float] = None


class EMProviderFilters(BaseModel):
    """Filters applied to the EM patterns by provider query."""
    health_system: Optional[str] = None
    provider_id: Optional[str] = None


class EMProviderResponse(StandardEnvelope):
    """Response envelope for /api/em_patterns/by_provider."""
    mode: str = Field(..., description="Authentication mode (local or app)")
    filters: Optional[EMProviderFilters] = None
    rows: List[dict]  # Keep as dict for now to match existing behavior
    timing: TimingInfo
    sql: Optional[dict] = Field(None, description="SQL query info for debugging")

