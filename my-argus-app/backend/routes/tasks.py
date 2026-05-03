# my-argus-app/backend/routes/tasks.py
"""
Tasks API routes - PostgreSQL version.
"""
import json
from typing import Optional, List
from datetime import date, datetime
from fastapi import APIRouter, Depends, HTTPException, Query
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql, run_sql_returning
from backend.queries import tasks as task_queries
from backend.models.tasks import Task, TaskCreate, TaskUpdate

router = APIRouter(prefix="/api/tasks", tags=["tasks"])


def _serialize_lists(task_dict: dict) -> dict:
    """Convert list fields to JSON strings for SQL."""
    list_fields = ['blocked_by_task_ids', 'related_message_ids', 'related_note_ids', 'related_event_ids', 'tags', 'reasoning_history']
    for field in list_fields:
        if field in task_dict and task_dict[field] is not None:
            if isinstance(task_dict[field], list):
                task_dict[field] = json.dumps(task_dict[field])
    return task_dict


def _deserialize_lists(row: dict) -> dict:
    """Convert JSON string fields back to lists."""
    list_fields = ['blocked_by_task_ids', 'related_message_ids', 'related_note_ids', 'related_event_ids', 'tags', 'reasoning_history']
    for field in list_fields:
        if field in row and row[field] is not None:
            if isinstance(row[field], str):
                try:
                    row[field] = json.loads(row[field])
                except:
                    row[field] = []  # Default to empty list on parse error
            # PostgreSQL JSONB returns dict/list directly - no conversion needed
    return row


async def _get_user_id(conn, user: User) -> int:
    """Look up user_id from email/username."""
    # For now, assume username = 'robert' for the dev user
    result = await run_sql(
        conn,
        "SELECT user_id FROM users WHERE username = %(username)s",
        {"username": "robert"}
    )
    if not result:
        raise HTTPException(404, "User not found in database")
    return result[0]["user_id"]


@router.get("", response_model=List[Task])
async def list_tasks(
    status: Optional[str] = Query(None, description="Filter by status"),
    sphere_id: Optional[str] = Query(None, description="Filter by sphere"),
    scope_id: Optional[str] = Query(None, description="Filter by scope"),
    priority: Optional[str] = Query(None, description="Filter by priority"),
    due_before: Optional[date] = Query(None, description="Due date before"),
    due_after: Optional[date] = Query(None, description="Due date after"),
    include_completed: bool = Query(True, description="Include completed tasks"),
    limit: int = Query(100, le=1000),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List all tasks for the current user with optional filters.
    """
    user_id = await _get_user_id(conn, user)
    
    filters = {
        "status": status,
        "sphere_id": sphere_id,
        "scope_id": scope_id,
        "priority": priority,
        "due_before": str(due_before) if due_before else None,
        "due_after": str(due_after) if due_after else None,
        "include_completed": include_completed,
        "limit": limit,
    }
    # Remove None values
    filters = {k: v for k, v in filters.items() if v is not None}
    
    sql, params = task_queries.get_tasks_query(user_id, filters)
    rows = await run_sql(conn, sql, params)
    
    return [_deserialize_lists(row) for row in rows]


@router.get("/{task_id}", response_model=Task)
async def get_task(
    task_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get a single task by ID.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = task_queries.get_task_by_id_query(task_id, user_id)
    rows = await run_sql(conn, sql, params)
    
    if not rows:
        raise HTTPException(404, f"Task {task_id} not found")
    
    return _deserialize_lists(rows[0])


@router.post("", response_model=dict)
async def create_task(
    task: TaskCreate,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Create a new task with changelog tracking.
    """
    import uuid
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    task_dict = task.model_dump(exclude_none=True)
    
    # Generate task_id (required for partitioned table)
    task_dict["task_id"] = f"task_{uuid.uuid4().hex[:12]}"
    task_dict["optimization_status"] = "manual_init"
    
    # Normalize priority to match DB constraint: urgent, high, normal, low
    priority_map = {"medium": "normal", "p1": "urgent", "p2": "high", "p3": "normal", "p4": "low"}
    if task_dict.get("priority") in priority_map:
        task_dict["priority"] = priority_map[task_dict["priority"]]
    
    # Ensure scope_id has a default (required for partitioning)
    if not task_dict.get("scope_id"):
        task_dict["scope_id"] = "_unclassified"
    
    task_dict = _serialize_lists(task_dict)
    sql, params = task_queries.create_task_query(user_id, task_dict)
    
    # PostgreSQL RETURNING gives us the created row
    created = await run_sql_returning(conn, sql, params)
    
    # task_id is already set in task_dict
    task_id = task_dict["task_id"]
    
    # Log creation to unified changelog (non-blocking)
    if task_id and created:
        print(f"[tasks] Attempting to log creation for {task_id}")
        try:
            entity_data = {
                "title": task_dict.get("title"),
                "status": task_dict.get("status", "pending"),
                "priority": task_dict.get("priority"),
                "energy_level": task_dict.get("energy_level"),
                "due_date": str(task_dict.get("due_date")) if task_dict.get("due_date") else None,
                "scope_id": task_dict.get("scope_id"),
                "sphere_id": task_dict.get("sphere_id"),
            }
            await changelog_service.log_create(
                conn=conn,
                user_id=user_id,
                entity_type="task",
                entity_id=str(task_id),
                change_source="manual",
                entity_data=entity_data,
                reasoning="Task created",
            )
            print(f"[tasks] Successfully logged creation for {task_id}")
        except Exception as e:
            print(f"[tasks] Warning: Failed to log changelog: {e}")
    
    return {"success": True, "task_id": task_id}


@router.put("/{task_id}", response_model=dict)
async def update_task(
    task_id: str,
    updates: TaskUpdate,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update a task with changelog tracking.
    """
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    # Verify task exists and get current state
    check_sql, check_params = task_queries.get_task_by_id_query(task_id, user_id)
    existing = await run_sql(conn, check_sql, check_params)
    if not existing:
        raise HTTPException(404, f"Task {task_id} not found")
    
    existing_task = _deserialize_lists(existing[0])
    updates_dict = updates.model_dump(exclude_none=True)
    
    if not updates_dict:
        return {"success": True, "message": "No updates provided"}
    
    # Normalize priority to match DB constraint: urgent, high, normal, low
    priority_map = {"medium": "normal", "p1": "urgent", "p2": "high", "p3": "normal", "p4": "low"}
    if updates_dict.get("priority") in priority_map:
        updates_dict["priority"] = priority_map[updates_dict["priority"]]
    
    # Build changes list for changelog
    def normalize_datetime_str(val):
        """Normalize datetime strings for comparison (handle T vs space separator)."""
        if val is None:
            return None
        if isinstance(val, (date, datetime)):
            val = str(val)
        if isinstance(val, str) and ('T' in val or '-' in val):
            # Normalize: replace T with space, strip timezone info for comparison
            return val.replace('T', ' ').split('+')[0].split('Z')[0].strip()
        return val
    
    datetime_fields = ['due_date', 'scheduled_start', 'scheduled_end', 'completed_at', 'created_at', 'updated_at']
    
    old_values = {}
    new_values = {}
    for field, new_val in updates_dict.items():
        if field == "reasoning_history":
            continue
        old_val = existing_task.get(field)
        
        # Normalize datetime fields for comparison
        if field in datetime_fields:
            old_normalized = normalize_datetime_str(old_val)
            new_normalized = normalize_datetime_str(new_val)
            if old_normalized != new_normalized:
                old_values[field] = old_normalized
                new_values[field] = new_normalized
        else:
            # Convert dates for comparison
            if isinstance(old_val, (date, datetime)):
                old_val = str(old_val)
            if isinstance(new_val, (date, datetime)):
                new_val = str(new_val)
            if old_val != new_val:
                old_values[field] = old_val
                new_values[field] = new_val
    
    # If user manually updates after AI optimization, set status to manual_override
    if existing_task.get("optimization_status") == "ai_optimized":
        updates_dict["optimization_status"] = "manual_override"
    
    updates_dict = _serialize_lists(updates_dict)
    
    sql, params = task_queries.update_task_query(task_id, user_id, updates_dict)
    await run_sql_returning(conn, sql, params)
    
    # Log to unified changelog (non-blocking)
    if new_values:
        try:
            await changelog_service.log_update(
                conn=conn,
                user_id=user_id,
                entity_type="task",
                entity_id=str(task_id),
                change_source="manual",
                old_values=old_values,
                new_values=new_values,
            )
        except Exception as e:
            print(f"[tasks] Warning: Failed to log changelog: {e}")
    
    return {"success": True}


@router.post("/{task_id}/complete", response_model=dict)
async def complete_task(
    task_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Mark a task as completed.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = task_queries.complete_task_query(task_id, user_id)
    await run_sql_returning(conn, sql, params)
    
    return {"success": True}


@router.delete("/{task_id}", response_model=dict)
async def delete_task(
    task_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete a task with changelog tracking.
    """
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    # Get task before deletion for changelog
    check_sql, check_params = task_queries.get_task_by_id_query(task_id, user_id)
    existing = await run_sql(conn, check_sql, check_params)
    
    entity_data = None
    if existing:
        existing_task = existing[0]
        entity_data = {
            "title": existing_task.get("title"),
            "status": existing_task.get("status"),
            "priority": existing_task.get("priority"),
            "scope_id": existing_task.get("scope_id"),
            "sphere_id": existing_task.get("sphere_id"),
        }
    
    # Delete first
    sql, params = task_queries.delete_task_query(task_id, user_id)
    await run_sql(conn, sql, params)
    
    # Log to changelog (non-blocking)
    if entity_data:
        try:
            await changelog_service.log_delete(
                conn=conn,
                user_id=user_id,
                entity_type="task",
                entity_id=str(task_id),
                change_source="manual",
                entity_data=entity_data,
                reasoning="Task deleted",
            )
        except Exception as e:
            print(f"[tasks] Warning: Failed to log changelog: {e}")
    
    return {"success": True}


@router.get("/{task_id}/history")
async def get_task_history(
    task_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get the change history for a task from bronze_entity_changelog.
    """
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    try:
        history = await changelog_service.get_changelog(
            conn=conn,
            user_id=user_id,
            entity_type="task",
            entity_id=str(task_id),
        )
        print(f"[tasks] Found {len(history) if history else 0} changelog entries for {task_id}")
    except Exception as e:
        print(f"[tasks] Warning: Failed to get changelog: {e}")
        history = []
    
    return {
        "task_id": task_id,
        "history": history or [],
    }
