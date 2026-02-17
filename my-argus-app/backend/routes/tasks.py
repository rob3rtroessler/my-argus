# my-argus-app/backend/routes/tasks.py
"""
Tasks API routes.
"""
import json
from typing import Optional, List
from datetime import date
from fastapi import APIRouter, Depends, HTTPException, Query
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql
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
        if field in row and row[field] is not None and isinstance(row[field], str):
            try:
                row[field] = json.loads(row[field])
            except:
                row[field] = []  # Default to empty list on parse error
    return row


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
    task_id: int,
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
    Create a new task.
    """
    user_id = await _get_user_id(conn, user)
    
    task_dict = _serialize_lists(task.model_dump(exclude_none=True))
    sql, params = task_queries.create_task_query(user_id, task_dict)
    
    await run_sql(conn, sql, params)
    
    # Get the created task (Databricks doesn't return RETURNING)
    # Query the most recent task with this title for this user
    result = await run_sql(
        conn,
        f"""
        SELECT task_id FROM {task_queries.TABLE} 
        WHERE user_id = :user_id AND title = :title 
        ORDER BY created_at DESC LIMIT 1
        """,
        {"user_id": user_id, "title": task.title}
    )
    
    task_id = result[0]["task_id"] if result else None
    
    return {"success": True, "task_id": task_id}


@router.put("/{task_id}", response_model=dict)
async def update_task(
    task_id: int,
    updates: TaskUpdate,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update a task.
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify task exists
    check_sql, check_params = task_queries.get_task_by_id_query(task_id, user_id)
    existing = await run_sql(conn, check_sql, check_params)
    if not existing:
        raise HTTPException(404, f"Task {task_id} not found")
    
    updates_dict = _serialize_lists(updates.model_dump(exclude_none=True))
    
    if not updates_dict:
        return {"success": True, "message": "No updates provided"}
    
    sql, params = task_queries.update_task_query(task_id, user_id, updates_dict)
    await run_sql(conn, sql, params)
    
    return {"success": True}


@router.post("/{task_id}/complete", response_model=dict)
async def complete_task(
    task_id: int,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Mark a task as completed.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = task_queries.complete_task_query(task_id, user_id)
    await run_sql(conn, sql, params)
    
    return {"success": True}


@router.delete("/{task_id}", response_model=dict)
async def delete_task(
    task_id: int,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete a task.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = task_queries.delete_task_query(task_id, user_id)
    await run_sql(conn, sql, params)
    
    return {"success": True}
