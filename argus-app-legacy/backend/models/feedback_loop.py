# argus-app/backend/models/feedback_loop.py
"""
Pydantic models for Feedback Loop (FBL) domain.

Response Models:
  - IngestionHistoryResponse  → Batch-level data
  - CodesetSummaryResponse    → Labelset-level aggregations
  - CodesetDetailResponse     → Case-level data
"""
from typing import List, Dict, Any, Optional
from pydantic import BaseModel


# =============================================================================
# Common
# =============================================================================

class TimingInfo(BaseModel):
    """Query execution timing metrics."""
    query_ms: float
    serialize_ms: float
    total_ms: float
    row_count: int


# =============================================================================
# Ingestion History (Batch-Level)
# =============================================================================

class IngestionHistoryResponse(BaseModel):
    """
    Response for /ingestion_history endpoint.
    Contains batch-level rows from gold_fbl_batch_summary view.
    """
    data: List[Dict[str, Any]]
    filters: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Codeset Summary (Labelset-Level)
# =============================================================================

class CodesetSummaryResponse(BaseModel):
    """
    Response for /codeset_summary endpoint.
    Contains labelset-level aggregations from gold_fbl_codeset_detail table.
    
    Each row includes:
      - fbl_procedures, fbl_diagnoses (the labelset)
      - total_count, auto_total, manual_total
      - 16 category counts (8 auto + 8 manual)
    """
    data: List[Dict[str, Any]]
    filters: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Thresholds (for confidence contextualization)
# =============================================================================

class ThresholdsResponse(BaseModel):
    """
    Response for /thresholds endpoint.
    Contains CPT and ICD threshold configurations from gold_thresholds table.
    
    Each row includes:
      - category ('CPT' or 'ICD')
      - thresholds_struct: JSON with thresholds_by_version and application_targets
    """
    data: List[Dict[str, Any]]
    filters: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Codeset Detail (Case-Level)
# =============================================================================

class CodesetDetailResponse(BaseModel):
    """
    Response for /codeset_detail endpoint.
    Contains case-level rows from silver_fbl_recon_case_summary.
    
    Each row includes prediction confidences, automation status, etc.
    """
    data: List[Dict[str, Any]]
    filters: Dict[str, Any]
    timing: TimingInfo
