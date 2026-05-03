# my-argus-app/backend/queries/events.py
"""SQL queries for Events - PostgreSQL version."""
from typing import Tuple, Dict, Any, Optional


def get_events_query(user_id: int, filters: dict = None) -> Tuple[str, dict]:
    """
    Build query to get events with optional filters.
    Returns (sql, params).
    """
    sql = """
        SELECT 
            e.*,
            s.name as sphere_name,
            s.color as sphere_color,
            sc.name as scope_name,
            sc.full_name as scope_full_name,
            sc.color as scope_color
        FROM events e
        LEFT JOIN spheres s ON e.sphere_id = s.sphere_id
        LEFT JOIN scopes sc ON e.scope_id = sc.scope_id
        WHERE e.user_id = %(user_id)s
    """
    params = {"user_id": user_id}
    
    if filters:
        if filters.get("status"):
            sql += " AND e.status = %(status)s"
            params["status"] = filters["status"]
        
        if filters.get("sphere_id"):
            sql += " AND e.sphere_id = %(sphere_id)s"
            params["sphere_id"] = filters["sphere_id"]
        
        if filters.get("scope_id"):
            sql += " AND e.scope_id = %(scope_id)s"
            params["scope_id"] = filters["scope_id"]
        
        if filters.get("event_type"):
            sql += " AND e.event_type = %(event_type)s"
            params["event_type"] = filters["event_type"]
        
        if filters.get("start_after"):
            sql += " AND e.start_time >= %(start_after)s"
            params["start_after"] = filters["start_after"]
        
        if filters.get("start_before"):
            sql += " AND e.start_time <= %(start_before)s"
            params["start_before"] = filters["start_before"]
        
        if filters.get("include_cancelled") is False:
            sql += " AND e.status != 'cancelled'"
    
    sql += " ORDER BY e.start_time ASC"
    
    if filters and filters.get("limit"):
        sql += f" LIMIT {int(filters['limit'])}"
    
    return sql, params


def get_event_by_id_query(event_id: str, user_id: int) -> Tuple[str, dict]:
    """Get single event by ID."""
    sql = """
        SELECT 
            e.*,
            s.name as sphere_name,
            s.color as sphere_color,
            sc.name as scope_name,
            sc.full_name as scope_full_name,
            sc.color as scope_color
        FROM events e
        LEFT JOIN spheres s ON e.sphere_id = s.sphere_id
        LEFT JOIN scopes sc ON e.scope_id = sc.scope_id
        WHERE e.event_id = %(event_id)s AND e.user_id = %(user_id)s
    """
    return sql, {"event_id": event_id, "user_id": user_id}


def create_event_query(user_id: int, event: dict) -> Tuple[str, dict]:
    """Build INSERT query for new event with RETURNING."""
    # Filter out None values
    fields = {k: v for k, v in event.items() if v is not None}
    fields["user_id"] = user_id
    
    columns = ", ".join(fields.keys())
    placeholders = ", ".join(f"%({k})s" for k in fields.keys())
    
    sql = f"""
        INSERT INTO events ({columns}, created_at)
        VALUES ({placeholders}, CURRENT_TIMESTAMP)
        RETURNING *
    """
    return sql, fields


def update_event_query(event_id: str, user_id: int, updates: dict) -> Tuple[str, dict]:
    """Build UPDATE query for event."""
    # Filter out None values
    fields = {k: v for k, v in updates.items() if v is not None}
    
    if not fields:
        return None, None
    
    set_clause = ", ".join(f"{k} = %({k})s" for k in fields.keys())
    
    sql = f"""
        UPDATE events
        SET {set_clause}, updated_at = CURRENT_TIMESTAMP
        WHERE event_id = %(event_id)s AND user_id = %(user_id)s
        RETURNING *
    """
    
    params = {**fields, "event_id": event_id, "user_id": user_id}
    return sql, params


def delete_event_query(event_id: str, user_id: int) -> Tuple[str, dict]:
    """Delete event."""
    sql = """
        DELETE FROM events
        WHERE event_id = %(event_id)s AND user_id = %(user_id)s
    """
    return sql, {"event_id": event_id, "user_id": user_id}
