# my-argus-app/backend/routes/events.py
"""
Events API routes - PostgreSQL version with full entity_history tracking.
"""
import json
from typing import Optional, List
from datetime import date, datetime
from fastapi import APIRouter, Depends, HTTPException, Query
from psycopg2.extras import Json as PgJson
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql, run_sql_returning
from backend.queries import events as event_queries
from backend.models.events import Event, EventCreate, EventUpdate

router = APIRouter(prefix="/api/events", tags=["events"])


def _serialize_lists(event_dict: dict) -> dict:
    """Convert list fields to JSON strings for SQL."""
    list_fields = ['attendees', 'related_task_ids', 'reminder_minutes', 'reasoning_history']
    for field in list_fields:
        if field in event_dict and event_dict[field] is not None:
            if isinstance(event_dict[field], list):
                event_dict[field] = json.dumps(event_dict[field])
    return event_dict


def _deserialize_lists(row: dict) -> dict:
    """Convert JSON string fields back to lists."""
    list_fields = ['attendees', 'related_task_ids', 'reminder_minutes', 'reasoning_history']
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


@router.get("", response_model=List[Event])
async def list_events(
    status: Optional[str] = Query(None, description="Filter by status"),
    sphere_id: Optional[str] = Query(None, description="Filter by sphere"),
    scope_id: Optional[str] = Query(None, description="Filter by scope"),
    event_type: Optional[str] = Query(None, description="Filter by event type"),
    start_after: Optional[datetime] = Query(None, description="Events starting after"),
    start_before: Optional[datetime] = Query(None, description="Events starting before"),
    include_cancelled: bool = Query(True, description="Include cancelled events"),
    limit: int = Query(100, le=1000),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List all events for the current user with optional filters.
    """
    user_id = await _get_user_id(conn, user)
    
    filters = {
        "status": status,
        "sphere_id": sphere_id,
        "scope_id": scope_id,
        "event_type": event_type,
        "start_after": str(start_after) if start_after else None,
        "start_before": str(start_before) if start_before else None,
        "include_cancelled": include_cancelled,
        "limit": limit,
    }
    # Remove None values
    filters = {k: v for k, v in filters.items() if v is not None}
    
    sql, params = event_queries.get_events_query(user_id, filters)
    rows = await run_sql(conn, sql, params)
    
    return [_deserialize_lists(row) for row in rows]


@router.get("/{event_id}", response_model=Event)
async def get_event(
    event_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get a single event by ID.
    """
    user_id = await _get_user_id(conn, user)
    
    sql, params = event_queries.get_event_by_id_query(event_id, user_id)
    rows = await run_sql(conn, sql, params)
    
    if not rows:
        raise HTTPException(404, f"Event {event_id} not found")
    
    return _deserialize_lists(rows[0])


@router.post("", response_model=dict)
async def create_event(
    event: EventCreate,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Create a new event with full history tracking.
    """
    import uuid
    
    user_id = await _get_user_id(conn, user)
    
    event_dict = event.model_dump(exclude_none=True)
    
    # Generate event_id
    event_id = f"evt_{uuid.uuid4().hex[:12]}"
    event_dict["event_id"] = event_id
    
    # Ensure scope_id has a default value (required for partitioning)
    if not event_dict.get("scope_id"):
        event_dict["scope_id"] = "_unclassified"
    
    event_dict = _serialize_lists(event_dict)
    sql, params = event_queries.create_event_query(user_id, event_dict)
    
    # PostgreSQL RETURNING gives us the created row
    created = await run_sql_returning(conn, sql, params)
    
    # Record creation in changelog
    if created:
        try:
            from backend.services import changelog_service
            
            entity_data = {
                "title": event_dict.get("title"),
                "scope_id": event_dict.get("scope_id"),
                "sphere_id": event_dict.get("sphere_id"),
                "start_time": str(event_dict.get("start_time")) if event_dict.get("start_time") else None,
                "end_time": str(event_dict.get("end_time")) if event_dict.get("end_time") else None,
                "location": event_dict.get("location"),
                "status": event_dict.get("status", "confirmed"),
            }
            
            await changelog_service.log_create(
                conn=conn,
                user_id=user_id,
                entity_type="event",
                entity_id=event_id,
                change_source="manual",
                entity_data=entity_data,
                reasoning="Event created",
            )
            print(f"[events] Changelog recorded for {event_id}")
        except Exception as e:
            print(f"[events] ERROR recording changelog: {e}")
    
    return {"success": True, "event_id": event_id}


@router.put("/{event_id}", response_model=dict)
async def update_event(
    event_id: str,
    updates: EventUpdate,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update an event with full history tracking for every field change.
    """
    user_id = await _get_user_id(conn, user)
    
    # Verify event exists and get current state
    check_sql, check_params = event_queries.get_event_by_id_query(event_id, user_id)
    existing = await run_sql(conn, check_sql, check_params)
    if not existing:
        raise HTTPException(404, f"Event {event_id} not found")
    
    existing_event = existing[0]
    updates_dict = updates.model_dump(exclude_none=True)
    
    if not updates_dict:
        return {"success": True, "message": "No updates provided"}
    
    # Track changes to each field
    old_scope_id = existing_event.get("scope_id")
    new_scope_id = updates_dict.get("scope_id", old_scope_id)
    scope_changed = "scope_id" in updates_dict and old_scope_id != new_scope_id
    
    # Build changes list for changelog
    from backend.services import changelog_service
    
    def normalize_datetime_str(val):
        """Normalize datetime strings for comparison (handle T vs space separator)."""
        if val is None:
            return None
        if isinstance(val, (date, datetime)):
            val = str(val)
        if isinstance(val, str):
            # Normalize: replace T with space, strip timezone info for comparison
            return val.replace('T', ' ').split('+')[0].split('Z')[0].strip()
        return val
    
    changes = []
    for field, new_value in updates_dict.items():
        old_value = existing_event.get(field)
        
        # Normalize datetime fields for comparison
        datetime_fields = ['start_time', 'end_time', 'created_at', 'updated_at']
        if field in datetime_fields:
            old_normalized = normalize_datetime_str(old_value)
            new_normalized = normalize_datetime_str(new_value)
            # Only record if actually different after normalization
            if old_normalized != new_normalized:
                changes.append({"field": field, "from": old_normalized, "to": new_normalized})
        else:
            # Convert datetime objects to strings for storage
            if isinstance(old_value, (date, datetime)):
                old_value = str(old_value)
            if isinstance(new_value, (date, datetime)):
                new_value = str(new_value)
            
            # Only record if value actually changed
            if old_value != new_value:
                changes.append({"field": field, "from": old_value, "to": new_value})
    
    # Handle scope change (requires DELETE + INSERT due to partitioning)
    if scope_changed:
        # Delete from old partition
        await run_sql(
            conn,
            """
            DELETE FROM events 
            WHERE event_id = %(event_id)s AND user_id = %(user_id)s AND scope_id = %(old_scope_id)s
            """,
            {"event_id": event_id, "user_id": user_id, "old_scope_id": old_scope_id}
        )
        
        # Merge updates into existing event
        for k, v in updates_dict.items():
            existing_event[k] = v
        existing_event["scope_id"] = new_scope_id
        existing_event["updated_at"] = datetime.utcnow()
        
        # Remove joined fields and auto-managed fields that aren't columns
        # or that create_event_query will add automatically
        fields_to_remove = [
            "sphere_name", "sphere_color", "scope_name", "scope_full_name", "scope_color",
            "created_at",  # create_event_query adds this automatically
            "user_id",     # create_event_query adds this from the parameter
        ]
        for jf in fields_to_remove:
            existing_event.pop(jf, None)
        
        existing_event = _serialize_lists(existing_event)
        
        # Re-insert into new partition
        sql, params = event_queries.create_event_query(user_id, existing_event)
        await run_sql_returning(conn, sql, params)
    else:
        # Normal update (no partition change)
        updates_dict = _serialize_lists(updates_dict)
        sql, params = event_queries.update_event_query(event_id, user_id, updates_dict)
        await run_sql_returning(conn, sql, params)
    
    # Log to unified changelog (non-blocking)
    if changes:
        try:
            await changelog_service.log_change(
                conn=conn,
                user_id=user_id,
                entity_type="event",
                entity_id=event_id,
                change_source="manual",
                changes=changes,
            )
        except Exception as e:
            print(f"[events] Warning: Failed to log changelog: {e}")
    
    return {"success": True}


@router.get("/{event_id}/history", response_model=List[dict])
async def get_event_history(
    event_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get the change history for an event.
    """
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    try:
        history = await changelog_service.get_changelog(
            conn=conn,
            user_id=user_id,
            entity_type="event",
            entity_id=event_id,
        )
    except Exception as e:
        print(f"[events] Warning: Failed to get changelog: {e}")
        history = []
    
    print(f"[events] Found {len(history)} changelog entries for {event_id}")
    
    return history


@router.delete("/{event_id}", response_model=dict)
async def delete_event(
    event_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete an event with history tracking.
    """
    from backend.services import changelog_service
    
    user_id = await _get_user_id(conn, user)
    
    # Get event details before deletion for history
    check_sql, check_params = event_queries.get_event_by_id_query(event_id, user_id)
    existing = await run_sql(conn, check_sql, check_params)
    
    entity_data = None
    if existing:
        existing_event = existing[0]
        entity_data = {
            "title": existing_event.get("title"),
            "scope_id": existing_event.get("scope_id"),
            "sphere_id": existing_event.get("sphere_id"),
            "start_time": str(existing_event.get("start_time")) if existing_event.get("start_time") else None,
            "status": existing_event.get("status"),
        }
    
    # Delete first
    sql, params = event_queries.delete_event_query(event_id, user_id)
    await run_sql(conn, sql, params)
    
    # Record deletion in changelog (non-blocking)
    if entity_data:
        try:
            await changelog_service.log_delete(
                conn=conn,
                user_id=user_id,
                entity_type="event",
                entity_id=event_id,
                change_source="manual",
                entity_data=entity_data,
                reasoning="Event deleted",
            )
        except Exception as e:
            print(f"[events] Warning: Failed to log changelog: {e}")
    
    return {"success": True}
