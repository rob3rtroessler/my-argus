# argus-app/backend/routes/curator.py
"""
FastAPI routes for Curator domain.

Endpoints:
  - /columns        → Available columns for hierarchy building
  - /distributions  → Column value distributions (Hierarchy Builder Modal)
  - /hierarchy      → Pre-aggregated hierarchy data from gold table (Sunburst + Modal)
  - /aggregate      → Hierarchical aggregated data (legacy, fallback)
  - /cases          → Case-level data (Case List tile)
  - /tickets        → Ticket CRUD (submit to CQA)
"""
import logging
import json
from typing import Any, Optional, List, Dict
from fastapi import APIRouter, Depends, Query, Request, HTTPException, Body
import orjson
from fastapi.responses import Response

from backend.dependencies import get_current_user, get_db_connection, User
from backend.services.curator_service import CuratorService
from backend.rbac import requires_role
from backend.models.curator import TicketCreate

router = APIRouter(prefix="/api/curator", tags=["curator"])
logger = logging.getLogger(__name__)


# =============================================================================
# Health Check
# =============================================================================

@router.get("/health")
async def health_check():
    """Simple health check to verify router is registered."""
    return {"status": "ok", "module": "curator"}


# =============================================================================
# Columns (metadata)
# =============================================================================

@router.get("/columns")
@requires_role()
async def get_columns(
    request: Request,
    user: User = Depends(get_current_user),
):
    """
    Get available columns for hierarchy building.
    Returns column metadata: name, display text, is_phi, is_too_detailed, etc.
    """
    response_data = CuratorService.get_columns(user=user)
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Distributions (for Hierarchy Builder Modal)
# =============================================================================

@router.get("/distributions")
@requires_role()
async def get_distributions(
    request: Request,
    columns: str = Query(default="", description="Comma-separated column names"),
    filters: str = Query(default="", description="JSON object with column filters"),
    date_from: str = Query(default="", description="Start date (YYYY-MM-DD)"),
    date_to: str = Query(default="", description="End date (YYYY-MM-DD)"),
    limit: int = Query(default=100, ge=1, le=1000, description="Max values per column"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Fetch column value distributions for the Hierarchy Builder Modal.
    Returns { column_name: [{ value, count, percentage }, ...] }
    """
    # Parse columns
    columns_list = [c.strip() for c in columns.split(",") if c.strip()] if columns else None
    
    # Parse filters JSON
    filters_dict = None
    if filters:
        try:
            filters_dict = json.loads(filters)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid filters JSON")
    
    response_data = await CuratorService.get_distributions(
        connection=connection,
        user=user,
        columns=columns_list,
        filters=filters_dict,
        date_from=date_from.strip() or None,
        date_to=date_to.strip() or None,
        limit=limit,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Hierarchy (from Gold Table - Primary data source for Sunburst + Modal)
# =============================================================================

@router.get("/hierarchy")
@requires_role()
async def get_hierarchy(
    request: Request,
    level: int = Query(default=0, ge=0, le=10, description="Hierarchy level (0=root, 1=first drill, etc.)"),
    filters: str = Query(default="", description="JSON object with dimension filters"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Fetch pre-aggregated hierarchy data from the gold table.
    
    This is the PRIMARY data source for the Sunburst and Hierarchy Builder.
    
    Returns:
      - nodes: Array of nodes at the requested level with:
        - case_count: Pre-calculated count
        - child_counts_json: Distribution of children (for next level)
        - percentage_of_parent: Pre-calculated percentage
        - preview_uci_list: Sample case IDs
        - top_codesets_json: Top CPT+ICD combinations
    """
    # Parse filters JSON
    filters_dict = None
    if filters:
        try:
            filters_dict = json.loads(filters)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid filters JSON")
    
    response_data = await CuratorService.get_hierarchy(
        connection=connection,
        user=user,
        level=level,
        filters=filters_dict,
    )
    
    return Response(
        content=orjson.dumps(response_data, default=str),
        media_type="application/json",
    )


# =============================================================================
# Aggregate (legacy fallback - for backwards compatibility)
# =============================================================================

@router.get("/aggregate")
@requires_role()
async def get_aggregate(
    request: Request,
    group_by: str = Query(..., description="Comma-separated column names for GROUP BY"),
    filters: str = Query(default="", description="JSON object with column filters"),
    date_from: str = Query(default="", description="Start date (YYYY-MM-DD)"),
    date_to: str = Query(default="", description="End date (YYYY-MM-DD)"),
    limit: int = Query(default=10000, ge=1, le=50000, description="Max rows"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Fetch hierarchical aggregated data for the Sunburst visualization.
    Returns rows with group_by columns + case_count.
    """
    # Parse group_by (required)
    group_by_list = [c.strip() for c in group_by.split(",") if c.strip()]
    if not group_by_list:
        raise HTTPException(status_code=400, detail="group_by is required and must contain at least one column")
    
    # Parse filters JSON
    filters_dict = None
    if filters:
        try:
            filters_dict = json.loads(filters)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid filters JSON")
    
    response_data = await CuratorService.get_aggregate(
        connection=connection,
        user=user,
        group_by=group_by_list,
        filters=filters_dict,
        date_from=date_from.strip() or None,
        date_to=date_to.strip() or None,
        limit=limit,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Cases (for Case List sampling)
# =============================================================================

@router.get("/cases")
@requires_role()
async def get_cases(
    request: Request,
    filters: str = Query(default="", description="JSON object with column filters"),
    date_from: str = Query(default="", description="Start date (YYYY-MM-DD)"),
    date_to: str = Query(default="", description="End date (YYYY-MM-DD)"),
    limit: int = Query(default=100, ge=1, le=1000, description="Page size"),
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    sample_random: bool = Query(default=False, description="Randomly sample cases"),
    user: User = Depends(get_current_user),
    connection: Any = Depends(get_db_connection),
):
    """
    Fetch case-level data for the Case List tile.
    Supports pagination and random sampling.
    """
    # Parse filters JSON
    filters_dict = None
    if filters:
        try:
            filters_dict = json.loads(filters)
        except json.JSONDecodeError:
            raise HTTPException(status_code=400, detail="Invalid filters JSON")
    
    response_data = await CuratorService.get_cases(
        connection=connection,
        user=user,
        filters=filters_dict,
        date_from=date_from.strip() or None,
        date_to=date_to.strip() or None,
        limit=limit,
        offset=offset,
        sample_random=sample_random,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump()),
        media_type="application/json",
    )


# =============================================================================
# Tickets
# =============================================================================

@router.get("/tickets")
@requires_role()
async def list_tickets(
    request: Request,
    status: str = Query(default="", description="Filter by status"),
    user: User = Depends(get_current_user),
):
    """
    List tickets for the current user.
    CMX users see all tickets, customers see only their health systems.
    """
    response_data = CuratorService.list_tickets(
        user=user,
        status=status.strip() or None,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump(), default=str),
        media_type="application/json",
    )


@router.get("/tickets/{ticket_id}")
@requires_role()
async def get_ticket(
    request: Request,
    ticket_id: str,
    user: User = Depends(get_current_user),
):
    """Get a single ticket by ID."""
    try:
        response_data = CuratorService.get_ticket(
            ticket_id=ticket_id,
            user=user,
        )
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
    
    return Response(
        content=orjson.dumps(response_data.model_dump(), default=str),
        media_type="application/json",
    )


@router.post("/tickets")
@requires_role()
async def create_ticket(
    request: Request,
    body: TicketCreate,
    user: User = Depends(get_current_user),
):
    """
    Create a new ticket (submit samples to CQA).
    """
    response_data = CuratorService.create_ticket(
        user=user,
        items=[item.model_dump() for item in body.items],
        metadata=body.metadata,
    )
    
    return Response(
        content=orjson.dumps(response_data.model_dump(), default=str),
        media_type="application/json",
    )


# =============================================================================
# JIRA Integration
# =============================================================================

@router.get("/jira/status")
@requires_role()
async def get_jira_status(
    request: Request,
    user: User = Depends(get_current_user),
):
    """Check if JIRA integration is configured and available."""
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    return {
        "configured": service.is_configured,
        "message": "JIRA integration is available" if service.is_configured else "JIRA not configured. Check environment variables.",
    }


@router.get("/jira/tickets")
@requires_role()
async def search_jira_tickets(
    request: Request,
    jql: str = Query(default="", description="JIRA Query Language filter"),
    project: str = Query(default="", description="JIRA project key"),
    max_results: int = Query(default=50, le=100),
    user: User = Depends(get_current_user),
):
    """
    Search JIRA tickets.
    
    Args:
        jql: Raw JQL query string (takes precedence if provided)
        project: JIRA project key (builds JQL if no raw jql provided)
        max_results: Maximum number of tickets to return (max 100)
    
    Returns:
        List of formatted tickets
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured. Check JIRA_BASE_URL, JIRA_EMAIL, and JIRA_API_TOKEN environment variables."
        )
    
    # Build JQL if not provided
    if not jql and project:
        jql = f"project = {project} ORDER BY created DESC"
    elif not jql:
        # Default: show recent tickets from any project
        jql = "ORDER BY created DESC"
    
    try:
        result = await service.search_tickets(
            jql=jql,
            max_results=max_results,
        )
        
        # Format tickets for Curator
        tickets = [
            service.format_ticket_for_curator(issue)
            for issue in result.get("issues", [])
        ]
        
        return {
            "tickets": tickets,
            "total": result.get("total", 0),
            "jql": jql,
        }
        
    except Exception as e:
        logger.error(f"JIRA search failed: {e}")
        raise HTTPException(status_code=500, detail=f"JIRA search failed: {str(e)}")


@router.get("/jira/tickets/{ticket_key}")
@requires_role()
async def get_jira_ticket(
    request: Request,
    ticket_key: str,
    full: bool = Query(default=False, description="Fetch all fields and rendered content"),
    user: User = Depends(get_current_user),
):
    """
    Get a single JIRA ticket by key.
    
    Args:
        ticket_key: JIRA issue key (e.g., "CQA-123")
        full: If true, returns ALL fields including description, comments, custom fields
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        if full:
            # Get complete ticket with all fields
            issue = await service.get_ticket_full(ticket_key)
            
            # Return both formatted summary AND raw data
            formatted = service.format_ticket_for_curator(issue)
            
            # Extract description (may be in Atlassian Document Format)
            fields = issue.get("fields", {})
            description = fields.get("description")
            
            # If description is ADF (dict), also get rendered version
            rendered_fields = issue.get("renderedFields", {})
            description_html = rendered_fields.get("description", "")
            
            # Get field names mapping (customfield_10001 -> "Health System")
            names = issue.get("names", {})
            
            return {
                **formatted,
                "description": description,
                "description_html": description_html,
                "all_fields": fields,
                "field_names": names,
                "rendered_fields": rendered_fields,
            }
        else:
            issue = await service.get_ticket(ticket_key)
            return service.format_ticket_for_curator(issue)
        
    except Exception as e:
        logger.error(f"Failed to get JIRA ticket {ticket_key}: {e}")
        raise HTTPException(status_code=404, detail=f"Ticket not found: {ticket_key}")


@router.get("/jira/fields")
@requires_role()
async def get_jira_fields(
    request: Request,
    user: User = Depends(get_current_user),
):
    """
    Get all JIRA field definitions.
    
    This tells you what fields exist in JIRA and their IDs.
    Useful for understanding custom fields like customfield_10001.
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        fields = await service.get_field_definitions()
        
        # Organize fields: standard vs custom
        standard_fields = []
        custom_fields = []
        
        for field in fields:
            field_info = {
                "id": field.get("id"),
                "name": field.get("name"),
                "custom": field.get("custom", False),
                "schema_type": field.get("schema", {}).get("type") if field.get("schema") else None,
            }
            
            if field.get("custom"):
                custom_fields.append(field_info)
            else:
                standard_fields.append(field_info)
        
        return {
            "standard_fields": sorted(standard_fields, key=lambda x: x["name"]),
            "custom_fields": sorted(custom_fields, key=lambda x: x["name"]),
            "total": len(fields),
        }
        
    except Exception as e:
        logger.error(f"Failed to get JIRA fields: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get JIRA fields: {str(e)}")


@router.get("/jira/projects")
@requires_role()
async def get_jira_projects(
    request: Request,
    user: User = Depends(get_current_user),
):
    """Get list of available JIRA projects."""
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        projects = await service.get_projects()
        return {
            "projects": [
                {
                    "key": p.get("key"),
                    "name": p.get("name"),
                    "id": p.get("id"),
                }
                for p in projects
            ]
        }
        
    except Exception as e:
        logger.error(f"Failed to get JIRA projects: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get JIRA projects: {str(e)}")


@router.get("/jira/boards/{board_id}/issues")
@requires_role()
async def get_board_issues(
    request: Request,
    board_id: int,
    jql: str = Query(default="", description="Additional JQL filter"),
    max_results: int = Query(default=50, le=100),
    user: User = Depends(get_current_user),
):
    """
    Get issues from a specific JIRA board.
    
    Use this for the DSRC board: /api/curator/jira/boards/1176/issues
    
    Args:
        board_id: The board ID (e.g., 1176 from URL)
        jql: Optional additional JQL filter
        max_results: Maximum number of tickets to return (max 100)
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        result = await service.get_board_issues(
            board_id=board_id,
            jql=jql if jql else None,
            max_results=max_results,
        )
        
        # Format tickets for Curator
        tickets = [
            service.format_ticket_for_curator(issue)
            for issue in result.get("issues", [])
        ]
        
        return {
            "tickets": tickets,
            "total": result.get("total", 0),
            "board_id": board_id,
        }
        
    except Exception as e:
        logger.error(f"Failed to get board issues: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get board issues: {str(e)}")


@router.get("/jira/boards/{board_id}")
@requires_role()
async def get_board_info(
    request: Request,
    board_id: int,
    user: User = Depends(get_current_user),
):
    """
    Get information about a JIRA board.
    
    Args:
        board_id: The board ID
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        board = await service.get_board_info(board_id)
        return {
            "id": board.get("id"),
            "name": board.get("name"),
            "type": board.get("type"),
            "project_key": board.get("location", {}).get("projectKey"),
            "project_name": board.get("location", {}).get("projectName"),
        }
        
    except Exception as e:
        logger.error(f"Failed to get board info: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get board info: {str(e)}")


@router.get("/jira/next-ticket-number")
@requires_role()
async def get_next_ticket_number(
    request: Request,
    project: str = Query(default="DSRC", description="JIRA project key"),
    user: User = Depends(get_current_user),
):
    """
    Get the next available ticket number for a project.
    
    Fetches the highest ticket number in the project and returns +1.
    
    Args:
        project: JIRA project key (default: "DSRC")
        
    Returns:
        Dict with next_number and next_key (e.g., {"next_number": 8, "next_key": "DSRC-8"})
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        next_number = await service.get_next_ticket_number(project)
        return {
            "next_number": next_number,
            "next_key": f"{project}-{next_number}",
            "project": project,
        }
        
    except Exception as e:
        logger.error(f"Failed to get next ticket number: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get next ticket number: {str(e)}")


@router.post("/jira/tickets")
@requires_role()
async def create_jira_ticket(
    request: Request,
    user: User = Depends(get_current_user),
):
    """
    Create a new JIRA ticket with all required DSRC fields.
    
    Request body (from buildJiraTicketPayload):
    {
        "project": "DSRC",
        "summary": "Ticket title",
        "description": "Optional description",
        "request_reason": "Recall Stage Training Data Collection",
        "data_source_type": "Automate",
        "date_range_start": "2024-01-01",
        "date_range_end": "2024-12-31",
        "requested_completion": "2024-12-31",
        "coding_required": "Yes",
        "case_count_requested": 100,
        "service_line": "Radiology",
        "sampling_conditions": { ... }
    }
    
    Returns:
        Created ticket info including key and URL
    """
    from backend.services.jira_service import get_jira_service
    from datetime import datetime
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        body = await request.json()
        
        project = body.get("project", "DSRC")
        summary = body.get("summary")
        description = body.get("description", "")
        
        if not summary:
            raise HTTPException(status_code=400, detail="Summary is required")
        
        # Extract fields from payload
        request_reason = body.get("request_reason", "")
        data_source_type = body.get("data_source_type", "")
        date_range_start = body.get("date_range_start", "")
        date_range_end = body.get("date_range_end", "")
        requested_completion = body.get("requested_completion", "")
        coding_required = body.get("coding_required", "Yes")
        case_count_requested = body.get("case_count_requested", 0)
        service_line = body.get("service_line", "")
        sampling_conditions = body.get("sampling_conditions")
        
        # Build custom fields for JIRA
        # DSRC Custom Field IDs:
        # - customfield_11424: Date Range Start (date)
        # - customfield_11425: Date Range End (date)
        # - customfield_11426: Case Count Requested (number)
        # - customfield_11428: Data Sourcing Request Reason (select)
        # - customfield_11430: Data Source Type (select)
        # - customfield_11431: Data Set Filters (textarea/json)
        # - customfield_11523: Coding/Grading/Annotation Required (select)
        # - customfield_10153: Service Line (multiselect)
        # - customfield_10265: Requested Completion (date)
        
        custom_fields = {}
        
        # Date Range Start (format: YYYY-MM-DD)
        if date_range_start:
            custom_fields["customfield_11424"] = date_range_start
        else:
            # Default to today
            custom_fields["customfield_11424"] = datetime.now().strftime("%Y-%m-%d")
        
        # Date Range End (format: YYYY-MM-DD)
        if date_range_end:
            custom_fields["customfield_11425"] = date_range_end
        else:
            # Default to 3 months from now
            custom_fields["customfield_11425"] = datetime.now().strftime("%Y-%m-%d")
        
        # Requested Completion (format: YYYY-MM-DD)
        if requested_completion:
            custom_fields["customfield_10265"] = requested_completion
        else:
            # Default to 30 days from now
            custom_fields["customfield_10265"] = datetime.now().strftime("%Y-%m-%d")
        
        # Case Count Requested (number)
        custom_fields["customfield_11426"] = float(case_count_requested or 0)
        
        # Data Sourcing Request Reason (select - needs value object)
        if request_reason:
            custom_fields["customfield_11428"] = {"value": request_reason}
        else:
            custom_fields["customfield_11428"] = {"value": "Other"}
        
        # Data Source Type (select - needs value object)
        if data_source_type:
            custom_fields["customfield_11430"] = {"value": data_source_type}
        else:
            custom_fields["customfield_11430"] = {"value": "Other"}
        
        # Coding/Grading/Annotation Required (select - needs value object)
        custom_fields["customfield_11523"] = {"value": coding_required or "Yes"}
        
        # Service Line (multiselect - needs array of value objects)
        if service_line:
            custom_fields["customfield_10153"] = [{"value": service_line}]
        else:
            # Default to a valid service line
            custom_fields["customfield_10153"] = [{"value": "Radiology"}]
        
        # Data Set Filters (textarea with JSON)
        if sampling_conditions:
            custom_fields["customfield_11431"] = sampling_conditions
        
        logger.info(f"Creating JIRA ticket with fields: {list(custom_fields.keys())}")
        
        result = await service.create_ticket(
            project_key=project,
            summary=summary,
            description=description,
            issue_type="Task",
            custom_fields=custom_fields,
        )
        
        return {
            "success": True,
            "key": result.get("key"),
            "id": result.get("id"),
            "url": f"{service.config.base_url.rstrip('/')}/browse/{result.get('key')}",
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to create JIRA ticket: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to create JIRA ticket: {str(e)}")


@router.put("/jira/tickets/{ticket_key}")
@requires_role()
async def update_jira_ticket(
    request: Request,
    ticket_key: str,
    user: User = Depends(get_current_user),
):
    """
    Update an existing JIRA ticket.
    
    Request body:
    {
        "summary": "Updated title",
        "description": "Updated description",
        "sampling_conditions": { ... }
    }
    
    Only provided fields will be updated.
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        body = await request.json()
        
        fields = {}
        
        if "summary" in body:
            fields["summary"] = body["summary"]
        
        if "description" in body:
            fields["description"] = body["description"]
        
        if "sampling_conditions" in body:
            fields["customfield_11431"] = body["sampling_conditions"]
        
        if not fields:
            raise HTTPException(status_code=400, detail="No fields to update")
        
        await service.update_ticket(ticket_key, fields)
        
        return {
            "success": True,
            "key": ticket_key,
            "url": f"{service.config.base_url.rstrip('/')}/browse/{ticket_key}",
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to update JIRA ticket {ticket_key}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to update JIRA ticket: {str(e)}")


@router.post("/jira/tickets/{ticket_key}/transition")
async def transition_jira_ticket(
    ticket_key: str,
    body: Dict = Body(...),
):
    """
    Transition a JIRA ticket to a new status.
    
    Body:
    {
        "target_status": "Triage"  // or "Staging", etc.
    }
    
    Returns:
        Transition result including success status
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    target_status = body.get("target_status")
    if not target_status:
        raise HTTPException(status_code=400, detail="target_status is required")
    
    try:
        result = await service.transition_ticket(ticket_key, target_status)
        
        if not result.get("success"):
            # Transition not available - return 200 with info (not an error)
            return {
                "success": False,
                "key": ticket_key,
                "message": result.get("error"),
                "available_transitions": result.get("available_transitions", []),
            }
        
        return {
            "success": True,
            "key": ticket_key,
            "to_status": result.get("to_status"),
            "url": f"{service.config.base_url.rstrip('/')}/browse/{ticket_key}",
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to transition JIRA ticket {ticket_key}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to transition JIRA ticket: {str(e)}")


@router.get("/jira/tickets/{ticket_key}/transitions")
async def get_jira_ticket_transitions(ticket_key: str):
    """
    Get available transitions for a JIRA ticket.
    Useful for debugging workflow issues.
    
    Returns:
        List of available transitions with id, name, and target status
    """
    from backend.services.jira_service import get_jira_service
    
    service = get_jira_service()
    
    if not service.is_configured:
        raise HTTPException(
            status_code=503,
            detail="JIRA integration is not configured."
        )
    
    try:
        transitions = await service.get_transitions(ticket_key)
        return {
            "ticket_key": ticket_key,
            "transitions": transitions,
        }
        
    except Exception as e:
        logger.error(f"Failed to get transitions for {ticket_key}: {e}")
        raise HTTPException(status_code=500, detail=f"Failed to get transitions: {str(e)}")
