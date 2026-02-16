# my-argus-app/backend/queries/tasks.py
"""SQL queries for Tasks."""

CATALOG = "dev"
SCHEMA = "tasks"
TABLE = f"{CATALOG}.{SCHEMA}.bronze_tasks"

# Spheres/Scopes for joins
SPHERES_TABLE = f"{CATALOG}.spheres.bronze_spheres"
SCOPES_TABLE = f"{CATALOG}.spheres.bronze_scopes"


def get_tasks_query(user_id: int, filters: dict = None) -> tuple[str, dict]:
    """
    Build query to get tasks with optional filters.
    Returns (sql, params).
    """
    sql = f"""
        SELECT 
            t.*,
            s.name as sphere_name,
            sc.name as scope_name
        FROM {TABLE} t
        LEFT JOIN {SPHERES_TABLE} s ON t.sphere_id = s.sphere_id
        LEFT JOIN {SCOPES_TABLE} sc ON t.scope_id = sc.scope_id
        WHERE t.user_id = :user_id
    """
    params = {"user_id": user_id}
    
    if filters:
        if filters.get("status"):
            sql += " AND t.status = :status"
            params["status"] = filters["status"]
        
        if filters.get("sphere_id"):
            sql += " AND t.sphere_id = :sphere_id"
            params["sphere_id"] = filters["sphere_id"]
        
        if filters.get("scope_id"):
            sql += " AND t.scope_id = :scope_id"
            params["scope_id"] = filters["scope_id"]
        
        if filters.get("priority"):
            sql += " AND t.priority = :priority"
            params["priority"] = filters["priority"]
        
        if filters.get("due_before"):
            sql += " AND t.due_date <= :due_before"
            params["due_before"] = filters["due_before"]
        
        if filters.get("due_after"):
            sql += " AND t.due_date >= :due_after"
            params["due_after"] = filters["due_after"]
        
        if filters.get("include_completed") is False:
            sql += " AND t.status != 'completed'"
    
    sql += " ORDER BY t.due_date ASC NULLS LAST, t.created_at DESC"
    
    if filters and filters.get("limit"):
        sql += f" LIMIT {int(filters['limit'])}"
    
    return sql, params


def get_task_by_id_query(task_id: int, user_id: int) -> tuple[str, dict]:
    """Get single task by ID."""
    sql = f"""
        SELECT 
            t.*,
            s.name as sphere_name,
            sc.name as scope_name
        FROM {TABLE} t
        LEFT JOIN {SPHERES_TABLE} s ON t.sphere_id = s.sphere_id
        LEFT JOIN {SCOPES_TABLE} sc ON t.scope_id = sc.scope_id
        WHERE t.task_id = :task_id AND t.user_id = :user_id
    """
    return sql, {"task_id": task_id, "user_id": user_id}


def create_task_query(user_id: int, task: dict) -> tuple[str, dict]:
    """Build INSERT query for new task."""
    # Filter out None values
    fields = {k: v for k, v in task.items() if v is not None}
    fields["user_id"] = user_id
    
    columns = ", ".join(fields.keys())
    placeholders = ", ".join(f":{k}" for k in fields.keys())
    
    sql = f"""
        INSERT INTO {TABLE} ({columns}, created_at)
        VALUES ({placeholders}, current_timestamp())
    """
    return sql, fields


def update_task_query(task_id: int, user_id: int, updates: dict) -> tuple[str, dict]:
    """Build UPDATE query for task."""
    # Filter out None values
    fields = {k: v for k, v in updates.items() if v is not None}
    
    if not fields:
        return None, None
    
    set_clause = ", ".join(f"{k} = :{k}" for k in fields.keys())
    
    sql = f"""
        UPDATE {TABLE}
        SET {set_clause}, updated_at = current_timestamp()
        WHERE task_id = :task_id AND user_id = :user_id
    """
    
    params = {**fields, "task_id": task_id, "user_id": user_id}
    return sql, params


def complete_task_query(task_id: int, user_id: int) -> tuple[str, dict]:
    """Mark task as completed."""
    sql = f"""
        UPDATE {TABLE}
        SET status = 'completed', 
            completed_at = current_timestamp(),
            updated_at = current_timestamp()
        WHERE task_id = :task_id AND user_id = :user_id
    """
    return sql, {"task_id": task_id, "user_id": user_id}


def delete_task_query(task_id: int, user_id: int) -> tuple[str, dict]:
    """Delete task."""
    sql = f"""
        DELETE FROM {TABLE}
        WHERE task_id = :task_id AND user_id = :user_id
    """
    return sql, {"task_id": task_id, "user_id": user_id}
