"""
Quality Report API Routes

Provides endpoints for customer-facing quality reports.
Uses sampled cases table instead of full cases table.

NOTE: This is SEPARATE from coding_quality routes.
All endpoints here query the sampled cases table, not the full cases table.
"""

from typing import Any

import orjson
from fastapi import APIRouter, Depends, Query, Request, HTTPException
from fastapi.responses import Response

from backend.config import settings
from backend.dependencies import get_current_user, get_db_connection, User
from backend.rbac import requires_role
from backend.queries.quality_report import get_sampled_cases, get_rule_ids
from backend.models.coding_quality import (
    CodingQualitySummaryResponse, 
    CodingQualitySummaryFilters,
    CodingQualityRuleIdsResponse,
    CodingQualityRuleIdsFilters,
)


router = APIRouter(prefix="/api/quality_report", tags=["Quality Report"])


@router.get("/rule_ids")
@requires_role()
async def get_report_rule_ids(
    request: Request,
    health_system: str = Query(default=""),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns list of rule IDs available in the SAMPLED CASES table.
    
    This only returns rule IDs that exist in the customer-facing sampled table,
    NOT the full internal analytics table.
    
    Query parameters:
      - health_system: Optional health system filter
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    rows, timing = await get_rule_ids(
        connection=connection,
        health_system=health_system.strip() or None,
    )
    
    filters = CodingQualityRuleIdsFilters(
        health_system=health_system.strip() or None,
    )
    
    response_data = CodingQualityRuleIdsResponse(
        mode=auth_mode,
        filters=filters,
        rows=rows,
        timing=timing,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.get("/cases")
@requires_role()
async def get_report_cases(
    request: Request,
    rule_id: str = Query(default=""),
    health_system: str = Query(default=""),
    limit: int = Query(default=0, ge=0, le=10000),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns sampled cases for a specific rule ID (customer-facing reports).
    
    Query parameters:
      - rule_id: Rule ID to filter cases (required)
      - health_system: Optional health system filter
      - limit: Optional cap on number of rows returned
    """
    # Validate required parameter
    if not rule_id or not rule_id.strip():
        raise HTTPException(status_code=400, detail="Missing required parameter: rule_id")
    
    # Get auth mode from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Cap limit to prevent DoS
    effective_limit = None
    if limit and limit > 0:
        effective_limit = min(limit, settings.MAX_ROWS)
    
    # Execute query
    rows, timing = await get_sampled_cases(
        connection=connection,
        rule_id=rule_id.strip(),
        health_system=health_system.strip() or None,
        limit=effective_limit,
    )
    
    # Build response (reuse existing model)
    filters = CodingQualitySummaryFilters(
        rule_id=rule_id.strip(),
        health_system=health_system.strip() or None,
        limit=effective_limit,
    )
    
    response_data = CodingQualitySummaryResponse(
        mode=auth_mode,
        filters=filters,
        rows=rows,
        timing=timing,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )

