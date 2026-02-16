# my-argus-app/backend/routes/spheres.py
"""
Spheres & Scopes API routes.
"""
import uuid
from typing import Optional, List
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql
from backend.queries import spheres as sphere_queries
from backend.models.spheres import Sphere, Scope

router = APIRouter(prefix="/api", tags=["spheres"])


# ============================================
# REQUEST MODELS
# ============================================

class CreateSphereRequest(BaseModel):
    name: str
    description: str = ""
    color: str = "#6366f1"
    icon: str = "bi-circle"
    aiPriorityWeight: float = 0.5
    gmailLabelName: Optional[str] = None


class CreateScopeRequest(BaseModel):
    sphereId: str
    name: str
    description: str = ""
    color: Optional[str] = None  # Inherit from sphere if null
    aiPriorityWeight: float = 0.5
    gmailLabelName: Optional[str] = None


async def _get_user_id(conn, user: User) -> int:
    """Look up user_id from email/username."""
    # For now, assume username = 'robert' for the dev user
    # TODO: Map email to username properly
    result = await run_sql(
        conn,
        "SELECT user_id FROM dev.users.bronze_users WHERE username = :username",
        {"username": "robert"}
    )
    if not result:
        raise HTTPException(404, "User not found in database")
    return result[0]["user_id"]


# ============================================
# SPHERES ENDPOINTS
# ============================================

@router.get("/spheres", response_model=List[dict])
async def list_spheres(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List all spheres accessible by the current user.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_spheres_query(user_id)
    rows = await run_sql(conn, sql, params)
    
    # Transform for frontend compatibility
    spheres = []
    for row in rows:
        sphere = {
            "id": row["sphere_id"],  # Frontend uses 'id'
            "sphereId": row["sphere_id"],
            "name": row["name"],
            "description": row["description"],
            "color": row["color"] or "#6366f1",
            "icon": row["icon"] or "bi-circle",
            "aiPrinciples": row.get("ai_principles"),
            "aiVoice": row.get("ai_voice"),
            "aiPriorityWeight": row.get("ai_priority_weight"),
            "gmailLabelName": row.get("gmail_label_name"),
            "isArchived": row.get("is_archived", False),
            "createdAt": row.get("created_at"),
            "updatedAt": row.get("updated_at"),
            "role": row.get("role"),
        }
        spheres.append(sphere)
    
    return spheres


@router.get("/spheres/{sphere_id}", response_model=dict)
async def get_sphere(
    sphere_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get a single sphere by ID.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_sphere_by_id_query(sphere_id, user_id)
    rows = await run_sql(conn, sql, params)
    
    if not rows:
        raise HTTPException(404, f"Sphere {sphere_id} not found")
    
    row = rows[0]
    return {
        "id": row["sphere_id"],
        "sphereId": row["sphere_id"],
        "name": row["name"],
        "description": row["description"],
        "color": row["color"] or "#6366f1",
        "icon": row["icon"] or "bi-circle",
        "aiPrinciples": row.get("ai_principles"),
        "aiVoice": row.get("ai_voice"),
        "aiPriorityWeight": row.get("ai_priority_weight"),
        "gmailLabelName": row.get("gmail_label_name"),
        "isArchived": row.get("is_archived", False),
        "createdAt": row.get("created_at"),
        "updatedAt": row.get("updated_at"),
        "role": row.get("role"),
    }


@router.post("/spheres", response_model=dict)
async def create_sphere(
    request: CreateSphereRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Create a new sphere.
    The current user becomes the owner.
    """
    user_id = await _get_user_id(conn, user)
    
    # Generate a unique sphere_id
    short_id = uuid.uuid4().hex[:8]
    sphere_id = f"sph_{short_id}"
    
    # Create the sphere
    sql, params = sphere_queries.create_sphere_query(
        sphere_id=sphere_id,
        name=request.name,
        description=request.description,
        color=request.color,
        icon=request.icon,
        user_id=user_id,
        ai_priority_weight=request.aiPriorityWeight,
        gmail_label_name=request.gmailLabelName,
    )
    await run_sql(conn, sql, params)
    
    # Add the user as the owner
    member_sql, member_params = sphere_queries.add_sphere_member_query(
        sphere_id=sphere_id,
        user_id=user_id,
        role="owner",
    )
    await run_sql(conn, member_sql, member_params)
    
    # Return the created sphere
    return {
        "id": sphere_id,
        "sphereId": sphere_id,
        "name": request.name,
        "description": request.description,
        "color": request.color,
        "icon": request.icon,
        "aiPriorityWeight": request.aiPriorityWeight,
        "gmailLabelName": request.gmailLabelName,
        "isArchived": False,
        "role": "owner",
    }


# ============================================
# SCOPES ENDPOINTS
# ============================================

@router.get("/scopes", response_model=List[dict])
async def list_scopes(
    sphere_id: Optional[str] = Query(None, description="Filter by sphere"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List all scopes accessible by the current user.
    Optionally filter by sphere_id.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_scopes_query(user_id, sphere_id=sphere_id)
    rows = await run_sql(conn, sql, params)
    
    # Transform for frontend compatibility
    scopes = []
    for row in rows:
        scope = {
            "id": row["scope_id"],  # Frontend uses 'id'
            "scopeId": row["scope_id"],
            "sphereId": row["sphere_id"],
            "name": row["name"],
            "fullName": row.get("full_name") or f"{row.get('sphere_name', '')}/{row['name']}",
            "description": row["description"],
            "color": row["color"],  # Can be null - inherit from sphere
            "icon": row["icon"],  # Scopes don't have icons
            "aiPrinciples": row.get("ai_principles"),
            "aiVoice": row.get("ai_voice"),
            "aiPriorityWeight": row.get("ai_priority_weight"),
            "gmailLabelName": row.get("gmail_label_name"),
            "isArchived": row.get("is_archived", False),
            "createdAt": row.get("created_at"),
            "updatedAt": row.get("updated_at"),
            "role": row.get("role"),
            # Sphere info for display
            "sphereName": row.get("sphere_name"),
            "sphereColor": row.get("sphere_color"),
            "sphereIcon": row.get("sphere_icon"),
            # Frontend compatibility
            "status": "active" if not row.get("is_archived") else "archived",
            "sharedWith": [],  # TODO: Get from scope_members
        }
        scopes.append(scope)
    
    return scopes


# NOTE: Stats endpoint MUST come before /scopes/{scope_id} to avoid "stats" being matched as a scope_id
@router.get("/scopes/stats", response_model=dict)
async def get_scope_stats(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get task stats for all scopes.
    Returns a dict of { scopeId: { totalTasks, openTasks, completedTasks } }
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_scope_stats_query(user_id)
    rows = await run_sql(conn, sql, params)
    
    stats = {}
    for row in rows:
        scope_id = row["scope_id"]
        if scope_id:
            stats[scope_id] = {
                "totalTasks": row["total_tasks"] or 0,
                "openTasks": row["open_tasks"] or 0,
                "completedTasks": row["completed_tasks"] or 0,
            }
    
    return stats


@router.post("/scopes", response_model=dict)
async def create_scope(
    request: CreateScopeRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Create a new scope under a sphere.
    The current user becomes the owner.
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify user has access to the parent sphere
    sphere_sql, sphere_params = sphere_queries.get_sphere_by_id_query(request.sphereId, user_id)
    sphere_rows = await run_sql(conn, sphere_sql, sphere_params)
    if not sphere_rows:
        raise HTTPException(404, f"Sphere {request.sphereId} not found or access denied")
    
    sphere = sphere_rows[0]
    
    # Generate a unique scope_id
    short_id = uuid.uuid4().hex[:8]
    scope_id = f"scp_{short_id}"
    
    # Build full_name as "SphereName/ScopeName"
    full_name = f"{sphere['name']}/{request.name}"
    
    # Create the scope
    sql, params = sphere_queries.create_scope_query(
        scope_id=scope_id,
        sphere_id=request.sphereId,
        name=request.name,
        description=request.description,
        color=request.color,
        user_id=user_id,
        full_name=full_name,
        ai_priority_weight=request.aiPriorityWeight,
        gmail_label_name=request.gmailLabelName,
    )
    await run_sql(conn, sql, params)
    
    # Add the user as the owner of the scope
    member_sql, member_params = sphere_queries.add_scope_member_query(
        scope_id=scope_id,
        user_id=user_id,
        role="owner",
    )
    await run_sql(conn, member_sql, member_params)
    
    # Return the created scope
    return {
        "id": scope_id,
        "scopeId": scope_id,
        "sphereId": request.sphereId,
        "name": request.name,
        "fullName": full_name,
        "description": request.description,
        "color": request.color,
        "aiPriorityWeight": request.aiPriorityWeight,
        "gmailLabelName": request.gmailLabelName,
        "isArchived": False,
        "role": "owner",
        "sphereName": sphere["name"],
        "sphereColor": sphere["color"],
        "status": "active",
        "sharedWith": [],
    }


@router.get("/scopes/{scope_id}", response_model=dict)
async def get_scope(
    scope_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get a single scope by ID.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_scope_by_id_query(scope_id, user_id)
    rows = await run_sql(conn, sql, params)
    
    if not rows:
        raise HTTPException(404, f"Scope {scope_id} not found")
    
    row = rows[0]
    return {
        "id": row["scope_id"],
        "scopeId": row["scope_id"],
        "sphereId": row["sphere_id"],
        "name": row["name"],
        "fullName": row.get("full_name") or f"{row.get('sphere_name', '')}/{row['name']}",
        "description": row["description"],
        "color": row["color"],
        "icon": row["icon"] or "bi-folder",
        "aiPrinciples": row.get("ai_principles"),
        "aiVoice": row.get("ai_voice"),
        "aiPriorityWeight": row.get("ai_priority_weight"),
        "gmailLabelName": row.get("gmail_label_name"),
        "isArchived": row.get("is_archived", False),
        "createdAt": row.get("created_at"),
        "updatedAt": row.get("updated_at"),
        "role": row.get("role"),
        "sphereName": row.get("sphere_name"),
        "sphereColor": row.get("sphere_color"),
        "sphereIcon": row.get("sphere_icon"),
        "status": "active" if not row.get("is_archived") else "archived",
        "sharedWith": [],
    }


@router.get("/spheres/{sphere_id}/scopes", response_model=List[dict])
async def list_scopes_for_sphere(
    sphere_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List all scopes under a specific sphere.
    """
    return await list_scopes(sphere_id=sphere_id, user=user, conn=conn)


# ============================================
# SPHERE STATS ENDPOINT
# ============================================

@router.get("/spheres/stats", response_model=dict)
async def get_sphere_stats(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get task stats for all spheres.
    Returns a dict of { sphereId: { totalTasks, openTasks, completedTasks } }
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = sphere_queries.get_sphere_stats_query(user_id)
    rows = await run_sql(conn, sql, params)
    
    stats = {}
    for row in rows:
        sphere_id = row["sphere_id"]
        if sphere_id:
            stats[sphere_id] = {
                "totalTasks": row["total_tasks"] or 0,
                "openTasks": row["open_tasks"] or 0,
                "completedTasks": row["completed_tasks"] or 0,
            }
    
    return stats
