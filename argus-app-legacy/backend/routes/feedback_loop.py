# argus-app/backend/routes/feedback_loop.py
"""
FastAPI routes for Feedback Loop (FBL) domain.

Endpoints:
  - /ingestion_history  → Batch-level summary (Ingestion & Summary tile)
  - /codeset_summary    → Labelset-level aggregations (Codeset Explorer tile)
  - /codeset_detail     → Case-level data (Codeset Detail tile)
"""
import logging
from typing import Any
from fastapi import APIRouter, Depends, Query, Request
import orjson
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.services.feedback_loop_service import FeedbackLoopService
from backend.rbac import requires_role

router = APIRouter(prefix="/api/fbl", tags=["feedback_loop"])
logger = logging.getLogger(__name__)


# =============================================================================
# Health Check
# =============================================================================

@router.get("/health")
async def health_check():
    """Simple health check to verify router is registered."""
    return {"status": "ok", "module": "feedback_loop"}


# =============================================================================
# Ingestion History (Batch-Level)
# =============================================================================

@router.get("/ingestion_history")
@requires_role()
async def get_ingestion_history(
    request: Request,
    hs: str = Query(default="", description="Comma-separated health system codes"),
    sl: str = Query(default="", description="Comma-separated service lines"),
    ifd_start: str = Query(default="", description="Start date (YYYY-MM-DD)"),
    ifd_end: str = Query(default="", description="End date (YYYY-MM-DD)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Batch-level summary from gold_fbl_batch_summary view.
    Used by Ingestion & Summary tile for timeline visualization.
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Parse comma-separated filter values
    hs_list = [x.strip() for x in hs.split(",") if x.strip()] if hs else None
    sl_list = [x.strip() for x in sl.split(",") if x.strip()] if sl else None
    
    response_data = await FeedbackLoopService.get_ingestion_history(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        hs=hs_list,
        sl=sl_list,
        ifd_start=ifd_start.strip() or None,
        ifd_end=ifd_end.strip() or None,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Codeset Summary (Labelset-Level)
# =============================================================================

@router.get("/codeset_summary")
@requires_role()
async def get_codeset_summary(
    request: Request,
    hs: str = Query(..., description="Health system code (required)"),
    sl: str = Query(..., description="Service line (required)"),
    match_category: str = Query(default="", description="8-category pattern, e.g. 'manual_cpt_match_picd_match_icds_match'"),
    batch_dates: str = Query(default="", description="Comma-separated batch dates"),
    limit: int = Query(default=10000, ge=1, le=100000, description="Max labelsets to return"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Labelset-level aggregations from gold_fbl_codeset_detail table.
    Used by Codeset Explorer tile for CPT+ICD breakdown with fingerprints.
    
    When match_category is provided, filters to labelsets with that pattern > 0,
    but returns FULL breakdown for context (auto + manual, all 8 categories).
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Parse batch dates
    batch_dates_list = [x.strip() for x in batch_dates.split(",") if x.strip()] if batch_dates else None
    
    # Clean match_category
    match_category_clean = match_category.strip().lower() if match_category else None
    
    try:
        response_data = await FeedbackLoopService.get_codeset_summary(
            connection=connection,
            user=user,
            auth_mode=auth_mode,
            hs=hs.strip(),
            sl=sl.strip(),
            match_category=match_category_clean,
            batch_dates=batch_dates_list,
            limit=limit,
        )
        
        return Response(
            content=orjson.dumps(response_data.model_dump()),
            media_type="application/json",
        )
    except Exception as e:
        import traceback
        error_trace = traceback.format_exc()
        logger.error(f"codeset_summary error: {error_trace}")
        return Response(
            content=orjson.dumps({"error": str(e)}),
            media_type="application/json",
            status_code=500,
        )


# =============================================================================
# Thresholds (for confidence contextualization)
# =============================================================================

@router.get("/thresholds")
@requires_role()
async def get_thresholds(
    request: Request,
    hs: str = Query(..., description="Health system code (required)"),
    sl: str = Query(..., description="Service line (required)"),
    category: str = Query(default="", description="Automation category (e.g., MR, IR)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Threshold configuration from gold_thresholds table.
    Returns CPT and ICD thresholds by version for confidence visualization.
    Used by Prediction Deep Dive modal to contextualize confidence distributions.
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    response_data = await FeedbackLoopService.get_thresholds(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        hs=hs.strip(),
        sl=sl.strip(),
        category=category.strip() or None,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Codeset Detail (Case-Level)
# =============================================================================

@router.get("/codeset_detail")
@requires_role()
async def get_codeset_detail(
    request: Request,
    hs: str = Query(..., description="Health system code (required)"),
    sl: str = Query(..., description="Service line (required)"),
    cpt: str = Query(..., description="CPT codes, comma-separated (required)"),
    icd: str = Query(..., description="ICD codes, comma-separated (required)"),
    batch_dates: str = Query(..., description="Batch dates, comma-separated (required)"),
    case_status: str = Query(default="Manual", description="Case status filter"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Case-level data from silver_fbl_recon_case_summary.
    Used by Codeset Detail tile for prediction confidence distributions.
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Parse comma-separated batch dates
    batch_dates_list = [d.strip() for d in batch_dates.split(',') if d.strip()]
    
    response_data = await FeedbackLoopService.get_codeset_detail(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        hs=hs.strip(),
        sl=sl.strip(),
        cpt=cpt.strip(),
        icd=icd.strip(),
        batch_dates=batch_dates_list,
        case_status=case_status.strip(),
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )
