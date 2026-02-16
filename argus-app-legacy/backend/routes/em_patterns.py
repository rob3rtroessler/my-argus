# argus-app/backend/routes/em_patterns.py
"""
FastAPI routes for EM Patterns domain.
"""
from typing import Optional, Any
from fastapi import APIRouter, Depends, Query, Request
from databricks import sql as dbsql
import orjson
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.services.em_patterns_service import EMPatternsService
from backend.rbac import requires_role


router = APIRouter(prefix="/api", tags=["em_patterns"])


@router.get("/em/patterns")
@requires_role(deny=["data_scientist"])  # Deny Data Science group
async def get_em_patterns(
    request: Request,
    health_system: str = Query(default=""),
    provider: str = Query(default=""),
    limit: int = Query(default=0, ge=0, le=10000),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),  # dbsql connection
):
    """
    Returns raw EM patterns rows for client-side aggregation.

    Filters:
      - health_system: optional equality on health_system_code
      - provider: optional equality on billing_provider_name
      - limit: optional cap on number of rows returned (defaults to full set)
    """
    # Get auth mode from request state (set by middleware or dependency)
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Call service layer
    response_data = await EMPatternsService.get_patterns(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        health_system=health_system.strip() or None,
        provider=provider.strip() or None,
        limit=limit if limit > 0 else None,
    )
    
    # Use orjson for fast serialization (~3-4s faster than standard json)
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


@router.get("/em_patterns/by_provider")
@requires_role(deny=["data_scientist"])  # Deny Data Science group
async def get_em_patterns_by_provider(
    request: Request,
    health_system: str = Query(default=""),
    provider_id: str = Query(default=""),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),  # dbsql connection
):
    """
    Returns EM patterns data grouped by provider from:
      user_temp.rroessler.hfhs_em_patterns_by_provider
      
    Filters:
      - health_system: case-insensitive LIKE on billing_provider_name
      - provider_id: case-insensitive equality on billing_provider_name
    """
    # Get auth mode from request state
    auth_mode = getattr(request.state, "auth_mode", "unknown")
    
    # Call service layer
    response_data = await EMPatternsService.get_by_provider(
        connection=connection,
        user=user,
        auth_mode=auth_mode,
        health_system=health_system.strip() or None,
        provider_id=provider_id.strip() or None,
    )
    
    # Use orjson for fast serialization
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )

