# my-argus-app/backend/routes/spheres.py
"""
Spheres & Scopes API routes - PostgreSQL version.
"""
import uuid
from typing import Optional, List
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql, run_sql_insert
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


class UpdateSphereRequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    color: Optional[str] = None
    icon: Optional[str] = None
    aiPriorityWeight: Optional[float] = None
    gmailLabelName: Optional[str] = None
    isArchived: Optional[bool] = None


class UpdateScopeRequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    color: Optional[str] = None
    aiPriorityWeight: Optional[float] = None
    gmailLabelName: Optional[str] = None
    isArchived: Optional[bool] = None
    sphereId: Optional[str] = None  # Allow moving scope to different sphere


async def _get_user_id(conn, user: User) -> int:
    """Get user_id from the authenticated user."""
    return user.user_id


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
    await run_sql_insert(conn, member_sql, member_params)
    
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


@router.patch("/spheres/{sphere_id}", response_model=dict)
async def update_sphere(
    sphere_id: str,
    request: UpdateSphereRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update a sphere (name, color, icon, etc.)
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify user has access to the sphere
    sphere_sql, sphere_params = sphere_queries.get_sphere_by_id_query(sphere_id, user_id)
    sphere_rows = await run_sql(conn, sphere_sql, sphere_params)
    if not sphere_rows:
        raise HTTPException(404, f"Sphere {sphere_id} not found or access denied")
    
    # Build update SET clause dynamically
    updates = []
    params = {"sphere_id": sphere_id}
    
    if request.name is not None:
        updates.append("name = %(name)s")
        params["name"] = request.name
    if request.description is not None:
        updates.append("description = %(description)s")
        params["description"] = request.description
    if request.color is not None:
        updates.append("color = %(color)s")
        params["color"] = request.color
    if request.icon is not None:
        updates.append("icon = %(icon)s")
        params["icon"] = request.icon
    if request.aiPriorityWeight is not None:
        updates.append("ai_priority_weight = %(ai_priority_weight)s")
        params["ai_priority_weight"] = request.aiPriorityWeight
    if request.gmailLabelName is not None:
        updates.append("gmail_label_name = %(gmail_label_name)s")
        params["gmail_label_name"] = request.gmailLabelName
    if request.isArchived is not None:
        updates.append("is_archived = %(is_archived)s")
        params["is_archived"] = request.isArchived
    
    if not updates:
        raise HTTPException(400, "No updates provided")
    
    updates.append("updated_at = CURRENT_TIMESTAMP")
    
    await run_sql(
        conn,
        f"UPDATE spheres SET {', '.join(updates)} WHERE sphere_id = %(sphere_id)s",
        params
    )
    
    # Return updated sphere
    return await get_sphere(sphere_id, user, conn)


@router.delete("/spheres/{sphere_id}")
async def delete_sphere(
    sphere_id: str,
    hard_delete: bool = Query(False, description="Permanently delete (default: archive)"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete a sphere. By default, archives it. Pass hard_delete=true to permanently remove.
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify user has access
    sphere_sql, sphere_params = sphere_queries.get_sphere_by_id_query(sphere_id, user_id)
    sphere_rows = await run_sql(conn, sphere_sql, sphere_params)
    if not sphere_rows:
        raise HTTPException(404, f"Sphere {sphere_id} not found or access denied")
    
    if hard_delete:
        # Delete sphere members first (foreign key)
        await run_sql(conn, "DELETE FROM sphere_members WHERE sphere_id = %(sphere_id)s", {"sphere_id": sphere_id})
        # Delete scopes (and their members)
        await run_sql(conn, "DELETE FROM scope_members WHERE scope_id IN (SELECT scope_id FROM scopes WHERE sphere_id = %(sphere_id)s)", {"sphere_id": sphere_id})
        await run_sql(conn, "DELETE FROM scopes WHERE sphere_id = %(sphere_id)s", {"sphere_id": sphere_id})
        # Delete the sphere
        await run_sql(conn, "DELETE FROM spheres WHERE sphere_id = %(sphere_id)s", {"sphere_id": sphere_id})
    else:
        # Soft delete (archive)
        await run_sql(
            conn,
            "UPDATE spheres SET is_archived = true, updated_at = CURRENT_TIMESTAMP WHERE sphere_id = %(sphere_id)s",
            {"sphere_id": sphere_id}
        )
        # Also archive all scopes in this sphere
        await run_sql(
            conn,
            "UPDATE scopes SET is_archived = true, updated_at = CURRENT_TIMESTAMP WHERE sphere_id = %(sphere_id)s",
            {"sphere_id": sphere_id}
        )
    
    return {"success": True, "sphere_id": sphere_id, "hard_delete": hard_delete}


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
    await run_sql_insert(conn, member_sql, member_params)
    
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


@router.patch("/scopes/{scope_id}", response_model=dict)
async def update_scope(
    scope_id: str,
    request: UpdateScopeRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update a scope (name, color, description, etc.)
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify user has access to the scope
    scope_sql, scope_params = sphere_queries.get_scope_by_id_query(scope_id, user_id)
    scope_rows = await run_sql(conn, scope_sql, scope_params)
    if not scope_rows:
        raise HTTPException(404, f"Scope {scope_id} not found or access denied")
    
    existing_scope = scope_rows[0]
    
    # Build update SET clause dynamically
    updates = []
    params = {"scope_id": scope_id}
    
    new_name = request.name if request.name is not None else existing_scope["name"]
    new_sphere_id = request.sphereId if request.sphereId is not None else existing_scope["sphere_id"]
    
    if request.name is not None:
        updates.append("name = %(name)s")
        params["name"] = request.name
    if request.description is not None:
        updates.append("description = %(description)s")
        params["description"] = request.description
    # Color: empty string "" means "clear/inherit from sphere", actual color value sets it
    # Note: empty string is not None, so this condition catches both "" and "#hexcolor"
    if request.color is not None:
        updates.append("color = %(color)s")
        # Empty string => store as NULL (inherit from sphere), otherwise store the color
        params["color"] = request.color if request.color else None
    if request.aiPriorityWeight is not None:
        updates.append("ai_priority_weight = %(ai_priority_weight)s")
        params["ai_priority_weight"] = request.aiPriorityWeight
    if request.gmailLabelName is not None:
        updates.append("gmail_label_name = %(gmail_label_name)s")
        params["gmail_label_name"] = request.gmailLabelName
    if request.isArchived is not None:
        updates.append("is_archived = %(is_archived)s")
        params["is_archived"] = request.isArchived
    if request.sphereId is not None:
        updates.append("sphere_id = %(sphere_id_new)s")
        params["sphere_id_new"] = request.sphereId
    
    # Update full_name if name or sphere changed
    if request.name is not None or request.sphereId is not None:
        # Get the sphere name
        sphere_result = await run_sql(
            conn,
            "SELECT name FROM spheres WHERE sphere_id = %(sphere_id)s",
            {"sphere_id": new_sphere_id}
        )
        if sphere_result:
            full_name = f"{sphere_result[0]['name']}/{new_name}"
            updates.append("full_name = %(full_name)s")
            params["full_name"] = full_name
    
    if not updates:
        raise HTTPException(400, "No updates provided")
    
    updates.append("updated_at = CURRENT_TIMESTAMP")
    
    await run_sql(
        conn,
        f"UPDATE scopes SET {', '.join(updates)} WHERE scope_id = %(scope_id)s",
        params
    )
    
    # Return updated scope
    return await get_scope(scope_id, user, conn)


@router.delete("/scopes/{scope_id}")
async def delete_scope(
    scope_id: str,
    hard_delete: bool = Query(False, description="Permanently delete (default: archive)"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete a scope. By default, archives it. Pass hard_delete=true to permanently remove.
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify user has access
    scope_sql, scope_params = sphere_queries.get_scope_by_id_query(scope_id, user_id)
    scope_rows = await run_sql(conn, scope_sql, scope_params)
    if not scope_rows:
        raise HTTPException(404, f"Scope {scope_id} not found or access denied")
    
    if hard_delete:
        # Delete scope members first (foreign key)
        await run_sql(conn, "DELETE FROM scope_members WHERE scope_id = %(scope_id)s", {"scope_id": scope_id})
        # Delete the scope
        await run_sql(conn, "DELETE FROM scopes WHERE scope_id = %(scope_id)s", {"scope_id": scope_id})
    else:
        # Soft delete (archive)
        await run_sql(
            conn,
            "UPDATE scopes SET is_archived = true, updated_at = CURRENT_TIMESTAMP WHERE scope_id = %(scope_id)s",
            {"scope_id": scope_id}
        )
    
    return {"success": True, "scope_id": scope_id, "hard_delete": hard_delete}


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


# ============================================
# COMPREHENSIVE COUNTS ENDPOINT
# ============================================

@router.get("/counts", response_model=dict)
async def get_entity_counts(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get counts of messages and tasks grouped by scope_id and sphere_id.
    Used to display counts in the sidebar navigation.
    
    Returns:
    {
        "byScope": { "scope_id": { "emails": N, "tasks": N } },
        "bySphere": { "sphere_id": { "emails": N, "tasks": N } },
        "unclassified": { "emails": N, "tasks": N },
        "total": { "emails": N, "tasks": N }
    }
    """
    user_id = await _get_user_id(conn, user)
    
    # Get email counts by scope
    email_by_scope = await run_sql(
        conn,
        """
        SELECT scope_id, COUNT(*) as count
        FROM messages
        WHERE user_id = %(user_id)s
          AND deleted_at IS NULL
          AND archived_at IS NULL
        GROUP BY scope_id
        """,
        {"user_id": user_id}
    )
    
    # Get email counts by sphere  
    email_by_sphere = await run_sql(
        conn,
        """
        SELECT sphere_id, COUNT(*) as count
        FROM messages
        WHERE user_id = %(user_id)s
          AND deleted_at IS NULL
          AND archived_at IS NULL
          AND sphere_id IS NOT NULL
        GROUP BY sphere_id
        """,
        {"user_id": user_id}
    )
    
    # Get task counts by scope
    task_by_scope = await run_sql(
        conn,
        """
        SELECT scope_id, COUNT(*) as count
        FROM tasks
        WHERE user_id = %(user_id)s
          AND deleted_at IS NULL
          AND archived_at IS NULL
        GROUP BY scope_id
        """,
        {"user_id": user_id}
    )
    
    # Get task counts by sphere
    task_by_sphere = await run_sql(
        conn,
        """
        SELECT sphere_id, COUNT(*) as count
        FROM tasks
        WHERE user_id = %(user_id)s
          AND deleted_at IS NULL
          AND archived_at IS NULL
          AND sphere_id IS NOT NULL
        GROUP BY sphere_id
        """,
        {"user_id": user_id}
    )
    
    # Get global unread email count (for navbar badge)
    unread_result = await run_sql(
        conn,
        """
        SELECT COUNT(*) as count
        FROM messages
        WHERE user_id = %(user_id)s
          AND is_read = false
          AND deleted_at IS NULL
          AND archived_at IS NULL
          AND gmail_is_trash = false
          AND gmail_is_spam = false
        """,
        {"user_id": user_id}
    )
    unread_emails = unread_result[0]["count"] if unread_result else 0
    
    # Get global open tasks count (for navbar badge)
    open_tasks_result = await run_sql(
        conn,
        """
        SELECT COUNT(*) as count
        FROM tasks
        WHERE user_id = %(user_id)s
          AND status != 'completed'
          AND status != 'cancelled'
          AND deleted_at IS NULL
          AND archived_at IS NULL
        """,
        {"user_id": user_id}
    )
    open_tasks = open_tasks_result[0]["count"] if open_tasks_result else 0
    
    # Build response
    by_scope = {}
    for row in email_by_scope:
        sid = row["scope_id"]
        if sid not in by_scope:
            by_scope[sid] = {"emails": 0, "tasks": 0}
        by_scope[sid]["emails"] = row["count"]
    
    for row in task_by_scope:
        sid = row["scope_id"]
        if sid not in by_scope:
            by_scope[sid] = {"emails": 0, "tasks": 0}
        by_scope[sid]["tasks"] = row["count"]
    
    by_sphere = {}
    for row in email_by_sphere:
        sid = row["sphere_id"]
        if sid not in by_sphere:
            by_sphere[sid] = {"emails": 0, "tasks": 0}
        by_sphere[sid]["emails"] = row["count"]
    
    for row in task_by_sphere:
        sid = row["sphere_id"]
        if sid not in by_sphere:
            by_sphere[sid] = {"emails": 0, "tasks": 0}
        by_sphere[sid]["tasks"] = row["count"]
    
    # Extract unclassified counts
    unclassified = by_scope.pop("_unclassified", {"emails": 0, "tasks": 0})
    
    # Calculate totals
    total_emails = sum(s["emails"] for s in by_scope.values()) + unclassified["emails"]
    total_tasks = sum(s["tasks"] for s in by_scope.values()) + unclassified["tasks"]
    
    return {
        "byScope": by_scope,
        "bySphere": by_sphere,
        "unclassified": unclassified,
        "total": {"emails": total_emails, "tasks": total_tasks},
        "unreadEmails": unread_emails,
        "openTasks": open_tasks,
    }
