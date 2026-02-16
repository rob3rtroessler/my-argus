# argus-app/backend/routes/coding_quality.py
"""
FastAPI routes for Coding Quality domain.
Includes rule IDs, case summaries, and comments.
"""
from typing import Optional, Any
from fastapi import APIRouter, Depends, Query, Request, Body
import orjson
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.services.coding_quality_service import CodingQualityService
from backend.models.coding_quality import CommentCreate, CommentUpdate, CommentRow, ConfigCreate, ConfigUpdate, ConfigRow
from backend.rbac import requires_role


router = APIRouter(prefix="/api/coding_quality", tags=["coding_quality"])


@router.get("/rule_ids")
@requires_role(deny=[])  # Allow everyone (any authenticated user)
async def get_rule_ids(
    request: Request,
    health_system: str = Query(default=""),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),  # dbsql connection
):
    """
    Returns list of distinct rule_ids available in the coding quality dataset.
    Includes metadata like case count and service lines for each rule.
    
    Query parameters:
      - health_system: Optional health system filter
    """
    # Get auth mode from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Call service layer
    response_data = await CodingQualityService.get_rule_ids(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        health_system=health_system.strip() or None,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.get("/summary")
@requires_role()  # Allow everyone (any authenticated user)
async def get_rule_id_cases(
    request: Request,
    rule_id: str = Query(default=""),
    health_system: str = Query(default=""),
    limit: int = Query(default=0, ge=0, le=10000),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),  # dbsql connection
):
    """
    Returns all cases for a specific rule ID.
    
    Query parameters:
      - rule_id: Rule ID to filter cases (required)
      - health_system: Optional health system filter
      - limit: Optional cap on number of rows returned
    """
    # Get auth mode from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Call service layer
    response_data = await CodingQualityService.get_rule_id_cases(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        rule_id=rule_id.strip(),
        health_system=health_system.strip() or None,
        limit=limit if limit > 0 else None,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.get("/slicer")
@requires_role()  # Allow everyone (any authenticated user)
async def get_slicer_data(
    request: Request,
    rule_id: str = Query(..., description="Rule ID to filter cases"),
    health_system: str = Query(default=""),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),  # dbsql connection
):
    """
    Returns slicer data for bar chart visualization from gold_cqa_cases_v1.
    
    Query parameters:
      - rule_id: Rule ID to filter cases (required)
      - health_system: Optional health system filter
    """
    # Get auth mode from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Call service layer
    response_data = await CodingQualityService.get_slicer_data(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        rule_id=rule_id.strip(),
        health_system=health_system.strip() or None,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data),
        media_type="application/json",
    )


# =============================================================================
# Comments Routes
# =============================================================================

@router.get("/comments")
@requires_role()  # Allow everyone (any authenticated user)
async def get_comments(
    request: Request,
    case_id: Optional[str] = Query(None, description="Unique identifier for the coding quality case"),
    rule_id: Optional[str] = Query(None, description="Filter comments by Rule ID"),
    location: Optional[str] = Query(None, description="Filter by location: GENERAL, ICD, CPT, MODIFIER"),
    code_value: Optional[str] = Query(None, description="Filter by specific code (e.g., R41.82)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Get comments for a specific coding quality case OR all cases in a rule.
    
    Query parameters:
      - case_id: Unique case identifier (required if rule_id is not provided)
      - rule_id: Rule ID to filter comments (optional, fetches all comments for the rule)
      - location: Optional filter for comment location (GENERAL, ICD, CPT, MODIFIER)
      - code_value: Optional filter for specific code (requires location to be set)
    
    Returns:
      - CommentsResponse with list of comments and timing metrics
    
    Examples:
      - GET /api/coding_quality/comments?case_id=xyz
        → Returns all comments for case xyz

      - GET /api/coding_quality/comments?rule_id=MLEN-BSP-2860-HFHS-1
        → Returns all comments for all cases within that rule
      
      - GET /api/coding_quality/comments?case_id=xyz&location=GENERAL
        → Returns only general comments for case xyz
      
      - GET /api/coding_quality/comments?case_id=xyz&location=ICD&code_value=R41.82
        → Returns only comments on ICD code R41.82 for case xyz
    """
    # Get auth mode and request ID from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    if not case_id and not rule_id:
        return Response(
            content=orjson.dumps({"detail": "Either case_id or rule_id must be provided"}),
            media_type="application/json",
            status_code=422,
        )

    # Call service layer
    response_data = await CodingQualityService.get_comments(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        request_id=request_id,
        case_id=case_id.strip() if case_id else None,
        rule_id=rule_id.strip() if rule_id else None,
        comment_location=location,
        code_value=code_value,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.post("/comments")
@requires_role()  # Allow everyone (any authenticated user)
async def create_comment(
    request: Request,
    comment_data: CommentCreate = Body(...),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Create a new comment on a coding quality case.
    
    Request body (JSON):
      - case_id: Unique case identifier (required)
      - comment_location: GENERAL, ICD, CPT, or MODIFIER (required)
      - code_value: Specific code (required for ICD/CPT/MODIFIER, NULL for GENERAL)
      - comment_text: Comment text, 1-5000 characters (required)
    
    Returns:
      - CommentCreateResponse with created comment details including auto-generated comment_id
    
    Note:
      - user_email is automatically set from the authenticated user
      - created_at is automatically set by the database
      - Validation ensures comment_text is not empty and code_value logic is correct
    
    Examples:
      POST /api/coding_quality/comments
      {
        "case_id": "xyz",
        "comment_location": "GENERAL",
        "code_value": null,
        "comment_text": "Overall documentation looks incomplete."
      }
      
      POST /api/coding_quality/comments
      {
        "case_id": "xyz",
        "comment_location": "ICD",
        "code_value": "R41.82",
        "comment_text": "This code appears to be too general."
      }
    """
    # Get auth mode and request ID from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    # Call service layer
    response_data = await CodingQualityService.create_comment(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        request_id=request_id,
        comment_data=comment_data,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
        status_code=201,  # 201 Created for POST
    )


@router.patch(
    "/comments/{comment_id}",
    response_model=CommentRow,
    status_code=200,
    tags=["Coding Quality", "Comments"],
)
@requires_role()  # All authenticated users can update their own comments
async def update_comment(
    comment_id: int,
    comment_data: CommentUpdate,
    request: Request,
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Update an existing comment's text.
    
    Authentication:
      - Required: User must be authenticated
      - Authorization: Only the comment owner can update their comment
    
    Business Rules:
      - Only the comment owner can edit their comment
      - Cannot edit soft-deleted comments
      - Comment text must be 1-5000 characters
      - Comment text cannot be empty or whitespace only
    
    Path Parameters:
      - comment_id: Unique identifier of the comment to update
    
    Request Body:
      - comment_text: New comment text (1-5000 characters)
    
    Response:
      - 200: Returns the updated CommentRow
      - 400: Validation error (e.g., empty text, too long)
      - 403: User doesn't own the comment
      - 404: Comment not found or already deleted
    
    Example:
      PATCH /api/coding_quality/comments/123
      {
        "comment_text": "Updated comment text here."
      }
    """
    # Get auth mode and request ID from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    # Call service layer (ownership check happens here)
    updated_comment = await CodingQualityService.update_comment(
        connection=connection,
        user=user,
        comment_id=comment_id,
        comment_data=comment_data,
        auth_mode=auth_mode,
        request_id=request_id,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(updated_comment.model_dump()),
        media_type="application/json",
        status_code=200,
    )


@router.delete(
    "/comments/{comment_id}",
    status_code=200,
    tags=["Coding Quality", "Comments"],
)
@requires_role()  # All authenticated users can delete their own comments
async def delete_comment(
    comment_id: int,
    request: Request,
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Soft delete an existing comment.
    
    Authentication:
      - Required: User must be authenticated
      - Authorization: Only the comment owner can delete their comment
    
    Business Rules:
      - Only the comment owner can delete their comment
      - Cannot delete already soft-deleted comments
      - Soft delete sets is_deleted=1 and deleted_at timestamp
      - Deleted comments are excluded from GET /comments responses
    
    Path Parameters:
      - comment_id: Unique identifier of the comment to delete
    
    Response:
      - 200: Returns success message
      - 403: User doesn't own the comment
      - 404: Comment not found or already deleted
    
    Example:
      DELETE /api/coding_quality/comments/123
      
      Response:
      {
        "success": true,
        "message": "Comment 123 deleted successfully",
        "request_id": "abc-123"
      }
    """
    # Get auth mode and request ID from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    # Call service layer (ownership check happens here)
    result = await CodingQualityService.delete_comment(
        connection=connection,
        user=user,
        comment_id=comment_id,
        auth_mode=auth_mode,
        request_id=request_id,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
        status_code=200,
    )


# =============================================================================
# Kaleidoscope Configuration Routes
# =============================================================================

@router.get("/configs")
@requires_role()  # Allow everyone (any authenticated user)
async def get_configs(
    request: Request,
    rule_id: Optional[str] = Query(None, description="Filter by rule ID"),
    include_global: bool = Query(True, description="Include global configs"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Get Kaleidoscope configurations visible to the current user.
    
    Returns configs that are:
      - Owned by the user, OR
      - Public AND (global OR matching rule_id)
    
    Query parameters:
      - rule_id: Optional rule ID to filter by
      - include_global: If true, include configs that apply to all rules
    
    Returns:
      - ConfigsResponse with list of configurations
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    response_data = await CodingQualityService.get_configs(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        request_id=request_id,
        rule_id=rule_id.strip() if rule_id else None,
        include_global=include_global,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.post("/configs")
@requires_role()  # Allow everyone (any authenticated user)
async def create_config(
    request: Request,
    config_data: ConfigCreate = Body(...),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Create a new Kaleidoscope configuration.
    
    Request body (JSON):
      - config_name: Display name (required, 1-200 chars)
      - config_description: Short description (optional, max 1000 chars)
      - rule_id: Rule ID this applies to (optional, NULL for global)
      - is_global: If true, applies to all rules (default false)
      - is_public: If true, visible to all users (default false)
      - config_json: Full configuration as JSON string (required)
    
    Returns:
      - ConfigCreateResponse with created config details
    
    Note:
      - user_email is automatically set from the authenticated user
      - created_at is automatically set by the database
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    response_data = await CodingQualityService.create_config(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        request_id=request_id,
        config_data=config_data,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
        status_code=201,
    )


@router.patch(
    "/configs/{config_id}",
    response_model=ConfigRow,
    status_code=200,
    tags=["Coding Quality", "Configurations"],
)
@requires_role()
async def update_config(
    config_id: int,
    config_data: ConfigUpdate,
    request: Request,
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Update an existing Kaleidoscope configuration.
    
    Only the config owner can update their configuration.
    Only provided fields will be updated.
    
    Path Parameters:
      - config_id: Unique identifier of the config to update
    
    Request Body (all optional):
      - config_name: New display name
      - config_description: New description
      - is_global: New global flag
      - is_public: New public flag
      - config_json: New configuration JSON
    
    Response:
      - 200: Returns the updated ConfigRow
      - 403: User doesn't own the config
      - 404: Config not found or deleted
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    updated_config = await CodingQualityService.update_config(
        connection=connection,
        user=user,
        config_id=config_id,
        config_data=config_data,
        auth_mode=auth_mode,
        request_id=request_id,
    )
    
    return Response(
        content=orjson.dumps(updated_config.model_dump()),
        media_type="application/json",
        status_code=200,
    )


@router.delete(
    "/configs/{config_id}",
    status_code=200,
    tags=["Coding Quality", "Configurations"],
)
@requires_role()
async def delete_config(
    config_id: int,
    request: Request,
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Soft delete a Kaleidoscope configuration.
    
    Only the config owner can delete their configuration.
    
    Path Parameters:
      - config_id: Unique identifier of the config to delete
    
    Response:
      - 200: Returns success message
      - 403: User doesn't own the config
      - 404: Config not found or already deleted
    """
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    result = await CodingQualityService.delete_config(
        connection=connection,
        user=user,
        config_id=config_id,
        auth_mode=auth_mode,
        request_id=request_id,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
        status_code=200,
    )


# =============================================================================
# EXCLUSION RULES ENDPOINTS
# =============================================================================

@router.get(
    "/exclusion_rules",
    tags=["Coding Quality", "Exclusion Rules"],
)
@requires_role()
async def list_exclusion_rules_endpoint(
    request: Request,
    rule_id: str = Query(..., description="The sample/dataset rule_id"),
    include_disabled: bool = Query(False, description="Include disabled rules"),
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Get all exclusion rules for a specific sample (rule_id).
    
    Query Parameters:
      - rule_id: The sample/dataset identifier
      - include_disabled: Whether to include disabled rules
    
    Response:
      - rows: List of exclusion rules
      - timing: Query performance metrics
    """
    result = await CodingQualityService.get_exclusion_rules(
        connection=connection,
        rule_id=rule_id,
        include_disabled=include_disabled,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.post(
    "/exclusion_rules",
    status_code=201,
    tags=["Coding Quality", "Exclusion Rules"],
)
@requires_role()
async def create_exclusion_rule_endpoint(
    request: Request,
    body: dict = Body(...),
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Create a new exclusion rule for a sample.
    
    Body:
      - rule_id: The sample/dataset identifier
      - rule_name: User-friendly name for the rule
      - conditions: List of condition objects [{codeType, operator, value}]
      - logic: 'AND' or 'OR' for combining conditions
    
    Response:
      - created rule object
    """
    result = await CodingQualityService.create_exclusion_rule(
        connection=connection,
        user=user,
        rule_id=body.get('rule_id'),
        rule_name=body.get('rule_name'),
        conditions=body.get('conditions', []),
        logic=body.get('logic', 'AND'),
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
        status_code=201,
    )


@router.put(
    "/exclusion_rules/{rule_id_pk}",
    tags=["Coding Quality", "Exclusion Rules"],
)
@requires_role()
async def update_exclusion_rule_endpoint(
    rule_id_pk: int,
    request: Request,
    body: dict = Body(...),
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Update an existing exclusion rule.
    
    Path Parameters:
      - rule_id_pk: Primary key of the rule to update
    
    Body (all optional):
      - rule_name: New name
      - conditions: New conditions
      - logic: New logic
      - is_enabled: Enable/disable the rule
    """
    result = await CodingQualityService.update_exclusion_rule(
        connection=connection,
        rule_id_pk=rule_id_pk,
        updates=body,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.delete(
    "/exclusion_rules/{rule_id_pk}",
    tags=["Coding Quality", "Exclusion Rules"],
)
@requires_role()
async def delete_exclusion_rule_endpoint(
    rule_id_pk: int,
    request: Request,
    user: User = Depends(get_current_user),
    connection=Depends(get_db_connection),
):
    """
    Soft delete an exclusion rule.
    
    Path Parameters:
      - rule_id_pk: Primary key of the rule to delete
    """
    result = await CodingQualityService.delete_exclusion_rule(
        connection=connection,
        rule_id_pk=rule_id_pk,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )

