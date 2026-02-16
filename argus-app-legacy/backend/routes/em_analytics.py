# argus-app/backend/routes/em_analytics.py
"""
FastAPI routes for E/M Analytics domain.
Provides EM billing patterns data for provider/coder analysis.
Supports multiple health systems (HFHS, MGB).
"""
from typing import Optional, Any
from fastapi import APIRouter, Depends, Query, Request
import orjson
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.services.em_analytics_service import EMAnalyticsService
from backend.rbac import requires_role


router = APIRouter(prefix="/api/em_analytics", tags=["em_analytics"])


@router.get("/raw")
@requires_role()
async def get_em_patterns_raw(
    request: Request,
    health_system: str = Query(default="HFHS", description="Health system (HFHS, MGB)"),
    limit: Optional[int] = Query(default=None, description="Row limit"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns raw EM patterns data for client-side aggregation.
    
    Query parameters:
      - health_system: Health system to query (HFHS, MGB)
      - limit: Optional row limit
    
    Response:
      - rows: Array of EM pattern records
      - timing: Query performance metrics
      - health_system: The queried health system
    """
    result = await EMAnalyticsService.get_patterns_raw(
        connection=connection,
        health_system=health_system,
        limit=limit,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.get("/summary")
@requires_role()
async def get_em_summary(
    request: Request,
    health_system: str = Query(default="HFHS", description="Health system (HFHS, MGB)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns summary statistics for EM patterns.
    
    Query parameters:
      - health_system: Health system to query (HFHS, MGB)
    
    Response:
      - stats: Summary statistics object
      - timing: Query performance metrics
    """
    result = await EMAnalyticsService.get_summary(
        connection=connection,
        health_system=health_system,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.get("/filters")
@requires_role()
async def get_em_filter_options(
    request: Request,
    health_system: str = Query(default="HFHS", description="Health system (HFHS, MGB)"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns filter options for dropdowns.
    
    Query parameters:
      - health_system: Health system to query (HFHS, MGB)
    
    Response:
      - options: Object with categories, specialties arrays
      - timing: Query performance metrics
    """
    result = await EMAnalyticsService.get_filter_options(
        connection=connection,
        health_system=health_system,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.get("/sources")
@requires_role()
async def get_em_data_sources(
    request: Request,
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns available data sources (health systems) with summary stats.
    Used by the data source modal to show available options.
    
    Response:
      - sources: Array of { health_system, provider_count, case_count }
      - timing: Query performance metrics
    """
    result = await EMAnalyticsService.get_data_sources(
        connection=connection,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )


@router.get("/benchmark")
@requires_role()
async def get_em_benchmark(
    request: Request,
    specialty: Optional[str] = Query(default=None, description="Filter by CMS specialty"),
    subcategory: Optional[str] = Query(default=None, description="Filter by E/M subcategory"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Returns CMS benchmark data for E/M billing patterns.
    Used for comparing actual provider patterns against national benchmarks.
    
    Query parameters:
      - specialty: Optional filter by CMS specialty (e.g., "INTERNAL MEDICINE")
      - subcategory: Optional filter by E/M subcategory (e.g., "Initial Hospital Care")
    
    Response:
      - rows: Array of benchmark records with cms_specialty, proc_code, em_level, benchmark_count, etc.
      - timing: Query performance metrics
    """
    result = await EMAnalyticsService.get_benchmark(
        connection=connection,
        specialty=specialty,
        subcategory=subcategory,
    )
    
    return Response(
        content=orjson.dumps(result),
        media_type="application/json",
    )
