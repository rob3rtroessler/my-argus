# my-argus-app/backend/queries/tasks.py
"""SQL queries for Tasks - PostgreSQL version."""
from typing import Tuple, Dict, Any, Optional


def get_tasks_query(user_id: int, filters: dict = None) -> Tuple[str, dict]:
    """
    Build query to get tasks with optional filters.
    Returns (sql, params).
    """
    sql = """
        SELECT 
            t.*,
            s.name as sphere_name,
            sc.name as scope_name
        FROM tasks t
        LEFT JOIN spheres s ON t.sphere_id = s.sphere_id
        LEFT JOIN scopes sc ON t.scope_id = sc.scope_id
        WHERE t.user_id = %(user_id)s
    """
    params = {"user_id": user_id}
    
    if filters:
        if filters.get("status"):
            sql += " AND t.status = %(status)s"
            params["status"] = filters["status"]
        
        if filters.get("sphere_id"):
            sql += " AND t.sphere_id = %(sphere_id)s"
            params["sphere_id"] = filters["sphere_id"]
        
        if filters.get("scope_id"):
            sql += " AND t.scope_id = %(scope_id)s"
            params["scope_id"] = filters["scope_id"]
        
        if filters.get("priority"):
            sql += " AND t.priority = %(priority)s"
            params["priority"] = filters["priority"]
        
        if filters.get("due_before"):
            sql += " AND t.due_date <= %(due_before)s"
            params["due_before"] = filters["due_before"]
        
        if filters.get("due_after"):
            sql += " AND t.due_date >= %(due_after)s"
            params["due_after"] = filters["due_after"]
        
        if filters.get("include_completed") is False:
            sql += " AND t.status != 'completed'"
    
    sql += " ORDER BY t.due_date ASC NULLS LAST, t.created_at DESC"
    
    if filters and filters.get("limit"):
        sql += f" LIMIT {int(filters['limit'])}"
    
    return sql, params


def get_task_by_id_query(task_id: str, user_id: int) -> Tuple[str, dict]:
    """Get single task by ID."""
    sql = """
        SELECT 
            t.*,
            s.name as sphere_name,
            sc.name as scope_name
        FROM tasks t
        LEFT JOIN spheres s ON t.sphere_id = s.sphere_id
        LEFT JOIN scopes sc ON t.scope_id = sc.scope_id
        WHERE t.task_id = %(task_id)s AND t.user_id = %(user_id)s
    """
    return sql, {"task_id": task_id, "user_id": user_id}


def create_task_query(user_id: int, task: dict) -> Tuple[str, dict]:
    """Build INSERT query for new task with RETURNING."""
    # Filter out None values
    fields = {k: v for k, v in task.items() if v is not None}
    fields["user_id"] = user_id
    
    columns = ", ".join(fields.keys())
    placeholders = ", ".join(f"%({k})s" for k in fields.keys())
    
    sql = f"""
        INSERT INTO tasks ({columns}, created_at)
        VALUES ({placeholders}, CURRENT_TIMESTAMP)
        RETURNING *
    """
    return sql, fields


def update_task_query(task_id: str, user_id: int, updates: dict) -> Tuple[str, dict]:
    """Build UPDATE query for task."""
    # Filter out None values
    fields = {k: v for k, v in updates.items() if v is not None}
    
    if not fields:
        return None, None
    
    set_clause = ", ".join(f"{k} = %({k})s" for k in fields.keys())
    
    sql = f"""
        UPDATE tasks
        SET {set_clause}, updated_at = CURRENT_TIMESTAMP
        WHERE task_id = %(task_id)s AND user_id = %(user_id)s
        RETURNING *
    """
    
    params = {**fields, "task_id": task_id, "user_id": user_id}
    return sql, params


def complete_task_query(task_id: str, user_id: int) -> Tuple[str, dict]:
    """Mark task as completed."""
    sql = """
        UPDATE tasks
        SET status = 'completed', 
            completed_at = CURRENT_TIMESTAMP,
            updated_at = CURRENT_TIMESTAMP
        WHERE task_id = %(task_id)s AND user_id = %(user_id)s
        RETURNING *
    """
    return sql, {"task_id": task_id, "user_id": user_id}


def delete_task_query(task_id: str, user_id: int) -> Tuple[str, dict]:
    """Delete task."""
    sql = """
        DELETE FROM tasks
        WHERE task_id = %(task_id)s AND user_id = %(user_id)s
    """
    return sql, {"task_id": task_id, "user_id": user_id}
