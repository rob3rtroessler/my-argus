"""
Customer Validation API Routes

Provides endpoints for customer validation module.
Uses constitution cases table (curated benchmark cases).

NOTE: This is the customer-facing validation module.
All endpoints here query the constitution cases table.
"""

from typing import Any, List, Optional

import orjson
from fastapi import APIRouter, Depends, Query, Request, Body, HTTPException
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.rbac import requires_role
from backend.queries.customer_validation import get_validation_cases, get_validation_summary, get_validation_sources, update_case_status
from backend.queries.validation_feedback import (
    get_feedback_for_code,
    get_feedback_for_case,
    get_feedback_summary_for_cases,
    insert_feedback,
    get_feedback_by_id,
    update_feedback,
    delete_feedback,
)
from backend.models.validation_feedback import (
    ValidationFeedbackCreate,
    ValidationFeedbackUpdate,
    ValidationFeedbackRow,
)
from backend.models.common import TimingInfo
from pydantic import BaseModel


class CaseStatusUpdate(BaseModel):
    """Request body for updating case status."""
    is_constitutional_case: Optional[bool] = None


router = APIRouter(prefix="/api/customer_validation", tags=["Customer Validation"])


@router.get("/sources")
@requires_role()
async def get_sources(
    request: Request,
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns available data sources (rule_ids) for customer validation.
    
    Each source represents a different curated dataset that can be loaded.
    
    Returns:
        Array of { rule_id, case_count, service_line_count, avg_score }
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    sources, timing = await get_validation_sources(connection=connection)
    
    response_data = {
        "mode": auth_mode,
        "sources": sources,
        "timing": timing,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


@router.get("/cases")
@requires_role()
async def get_cases(
    request: Request,
    rule_id: str = Query(default="", description="Rule ID to filter cases"),
    health_system: str = Query(default=""),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns cases for customer validation.
    
    Can filter by rule_id to load specific datasets.
    
    Table: dev.argus.silver_coding_quality_constitution_cases
    
    Query parameters:
      - rule_id: Optional rule_id to filter by specific dataset
      - health_system: Optional health system filter (rarely used)
    
    Returns:
        Standard envelope with rows array containing cases
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    rows, timing = await get_validation_cases(
        connection=connection,
        rule_id=rule_id.strip() or None,
        health_system=health_system.strip() or None,
    )
    
    response_data = {
        "mode": auth_mode,
        "filters": {
            "rule_id": rule_id.strip() or None,
            "health_system": health_system.strip() or None,
        },
        "rows": rows,
        "timing": timing,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


@router.get("/summary")
@requires_role()
async def get_summary(
    request: Request,
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns summary statistics for validation cases.
    
    Provides aggregate counts by service line and automation category,
    plus average scores across all cases.
    
    Returns:
        Standard envelope with summary object
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    summary, timing = await get_validation_summary(connection=connection)
    
    response_data = {
        "mode": auth_mode,
        "summary": summary,
        "timing": timing,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


@router.put("/cases/{case_id}/status")
@requires_role()
async def update_case_status_endpoint(
    request: Request,
    case_id: str,
    update_data: CaseStatusUpdate = Body(...),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Update case status (constitutional flag and/or case note).
    
    Path parameters:
      - case_id: The case identifier
      
    Request body:
      - is_constitutional_case: Optional boolean to mark as constitutional
      - case_note: Optional string for case-level note
    
    Returns:
        Updated case status fields
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    updated_case, timing = await update_case_status(
        connection=connection,
        case_id=case_id,
        is_constitutional_case=update_data.is_constitutional_case,
    )
    
    response_data = {
        "success": True,
        "case": updated_case,
        "timing": timing,
        "request_id": request_id,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


# =============================================================================
# Feedback Endpoints
# =============================================================================

@router.get("/feedback")
@requires_role()
async def get_case_feedback(
    request: Request,
    case_id: str = Query(..., description="Case ID to get feedback for"),
    code_value: Optional[str] = Query(None, description="Specific code to get feedback for"),
    code_type: Optional[str] = Query(None, description="Code type (CPT, ICD, MODIFIER)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Get feedback for a case or specific code.
    
    If code_value and code_type are provided, returns current + history for that code.
    Otherwise, returns all feedback for the entire case.
    
    Query parameters:
      - case_id: Case identifier (required)
      - code_value: Specific code to filter (optional)
      - code_type: Code type - CPT, ICD, or MODIFIER (required if code_value set)
    
    Returns:
        For specific code: { current, history }
        For entire case: { feedback_list }
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    if code_value and code_type:
        # Get feedback for specific code
        current, history, timing = await get_feedback_for_code(
            connection=connection,
            case_id=case_id,
            code_value=code_value,
            code_type=code_type,
        )
        
        response_data = {
            "success": True,
            "current": current,
            "history": history,
            "timing": timing,
            "request_id": request_id,
        }
    else:
        # Get all feedback for case
        feedback_list, timing = await get_feedback_for_case(
            connection=connection,
            case_id=case_id,
        )
        
        response_data = {
            "success": True,
            "feedback_list": feedback_list,
            "timing": timing,
            "request_id": request_id,
        }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


@router.post("/feedback/summary")
@requires_role()
async def get_feedback_summaries(
    request: Request,
    case_ids: List[str] = Body(..., description="List of case IDs"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Get feedback summaries for multiple cases (for case list display).
    
    Request body:
      - case_ids: Array of case IDs
    
    Returns:
        Array of { case_id, feedback_count, current_feedback_type, has_current_feedback }
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    summaries, timing = await get_feedback_summary_for_cases(
        connection=connection,
        case_ids=case_ids,
    )
    
    response_data = {
        "success": True,
        "summaries": summaries,
        "timing": timing,
        "request_id": request_id,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


@router.post("/feedback")
@requires_role()
async def create_feedback(
    request: Request,
    feedback_data: ValidationFeedbackCreate = Body(...),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Create or update feedback for a code.
    
    If feedback already exists for this code, the existing feedback is moved
    to history and the new feedback becomes current.
    
    Request body:
      - case_id: Case identifier
      - code_value: The specific code
      - code_type: CPT, ICD, or MODIFIER
      - feedback_type: agree or disagree
      - comment: Optional comment text
    
    Returns:
        The created feedback entry
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    created_feedback, timing = await insert_feedback(
        connection=connection,
        case_id=feedback_data.case_id,
        code_value=feedback_data.code_value,
        code_type=feedback_data.code_type,
        feedback_type=feedback_data.feedback_type,
        user_email=user.email,
        comment=feedback_data.comment,
        tenant=user.effective_scope.get('health_system'),
    )
    
    response_data = {
        "success": True,
        "feedback": created_feedback,
        "timing": timing,
        "request_id": request_id,
    }
    
    return Response(
        content=orjson.dumps(response_data, default=str),
        media_type="application/json",
    )


@router.put("/feedback/{feedback_id}")
@requires_role()
async def update_feedback_comment(
    request: Request,
    feedback_id: str,
    update_data: ValidationFeedbackUpdate = Body(...),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Update comment on an existing feedback entry.
    
    Only the owner (user who created) can update their feedback.
    
    Path parameters:
      - feedback_id: UUID of the feedback entry
    
    Request body:
      - comment: New comment text (or null to clear)
    
    Returns:
        The updated feedback entry
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    # Check ownership
    existing, _ = await get_feedback_by_id(connection, feedback_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Feedback not found")
    
    if existing["user_email"] != user.email:
        raise HTTPException(status_code=403, detail="Can only edit your own feedback")
    
    updated_feedback, timing = await update_feedback(
        connection=connection,
        feedback_id=feedback_id,
        comment=update_data.comment,
    )
    
    response_data = {
        "success": True,
        "feedback": updated_feedback,
        "timing": timing,
        "request_id": request_id,
    }
    
    return Response(
        content=orjson.dumps(response_data, default=str),
        media_type="application/json",
    )


@router.delete("/feedback/{feedback_id}")
@requires_role()
async def delete_feedback_entry(
    request: Request,
    feedback_id: str,
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Delete a feedback entry.
    
    Only the owner (user who created) can delete their feedback.
    Note: Deleting current feedback will leave no active feedback for the code.
    
    Path parameters:
      - feedback_id: UUID of the feedback entry
    
    Returns:
        Success status
    """
    request_id = getattr(request.state, "request_id", "unknown")
    
    # Check ownership
    existing, _ = await get_feedback_by_id(connection, feedback_id)
    if not existing:
        raise HTTPException(status_code=404, detail="Feedback not found")
    
    if existing["user_email"] != user.email:
        raise HTTPException(status_code=403, detail="Can only delete your own feedback")
    
    success, timing = await delete_feedback(
        connection=connection,
        feedback_id=feedback_id,
    )
    
    response_data = {
        "success": success,
        "timing": timing,
        "request_id": request_id,
    }
    
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )

