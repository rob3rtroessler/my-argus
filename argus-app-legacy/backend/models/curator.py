# argus-app/backend/models/curator.py
"""
Pydantic models for Curator domain.

Request/Response Models:
  - ColumnsResponse       → Available columns for hierarchy building
  - DistributionResponse  → Column value distributions
  - AggregateResponse     → Hierarchical aggregated data for sunburst
  - CasesResponse         → Case-level data for sampling
  - TicketResponse        → Ticket CRUD responses
"""
from typing import List, Dict, Any, Optional
from datetime import datetime
from pydantic import BaseModel, Field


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
# Column Metadata
# =============================================================================

class ColumnInfo(BaseModel):
    """Metadata about a single column available for hierarchy building."""
    column_name: str
    display_text: str
    is_phi: bool = False
    is_too_detailed: bool = False
    filter_type: str = "default"  # default, date_range, search
    loading_time: str = "fast"  # fast, slow


class ColumnsResponse(BaseModel):
    """Response for /columns endpoint."""
    columns: List[ColumnInfo]


# =============================================================================
# Distributions (for Hierarchy Builder Modal)
# =============================================================================

class DistributionValue(BaseModel):
    """A single value in a column distribution."""
    value: str
    count: int
    percentage: float


class DistributionResponse(BaseModel):
    """Response for /distributions endpoint."""
    distributions: Dict[str, List[DistributionValue]]
    metadata: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Aggregate (for Sunburst)
# =============================================================================

class AggregateResponse(BaseModel):
    """Response for /aggregate endpoint."""
    data: List[Dict[str, Any]]
    metadata: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Cases (for Case List sampling)
# =============================================================================

class CasesResponse(BaseModel):
    """Response for /cases endpoint."""
    cases: List[Dict[str, Any]]
    pagination: Dict[str, Any]
    timing: TimingInfo


# =============================================================================
# Tickets
# =============================================================================

class BasketItem(BaseModel):
    """A single item in the ticket basket."""
    health_system_code: str
    service_line: str
    automation_category: Optional[str] = None
    sample_count: int
    case_ids: List[str] = Field(default_factory=list)
    filters: Dict[str, Any] = Field(default_factory=dict)


class TicketCreate(BaseModel):
    """Request body for creating a new ticket."""
    items: List[BasketItem]
    metadata: Optional[Dict[str, Any]] = None


class TicketSummary(BaseModel):
    """Summary of a ticket for list views."""
    ticket_id: str
    status: str
    created_by: str
    created_at: datetime
    updated_at: datetime
    item_count: int
    total_cases: int
    health_systems: List[str]


class TicketDetail(BaseModel):
    """Full ticket details."""
    ticket_id: str
    status: str
    created_by: str
    created_at: datetime
    updated_at: datetime
    submitted_at: Optional[datetime] = None
    items: List[BasketItem]
    metadata: Optional[Dict[str, Any]] = None


class TicketsListResponse(BaseModel):
    """Response for /tickets list endpoint."""
    tickets: List[TicketSummary]
    timing: TimingInfo


class TicketResponse(BaseModel):
    """Response for single ticket operations."""
    ticket: TicketDetail
    timing: TimingInfo

