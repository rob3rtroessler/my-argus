"""
Messages Routes

API endpoints for viewing and managing synced emails.
Supports the new partitioned schema with scope_id as partition key.
"""

import logging
from datetime import datetime
from typing import Optional, List

from fastapi import APIRouter, Depends, HTTPException, Query, Body
from pydantic import BaseModel

from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/messages", tags=["messages"])


# Request models
class MessageUpdateRequest(BaseModel):
    is_read: Optional[bool] = None
    is_starred: Optional[bool] = None
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None


# =============================================================================
# ROUTES
# =============================================================================

@router.get("")
async def list_messages(
    limit: int = Query(50, le=10000),
    offset: int = 0,
    account_id: Optional[int] = None,
    is_unread: Optional[bool] = None,
    is_starred: Optional[bool] = None,
    scope_id: Optional[str] = None,
    sphere_id: Optional[str] = None,
    label: Optional[str] = None,
    search: Optional[str] = None,
    mailbox: Optional[str] = None,  # inbox, sent, or all (default)
    include_archived: bool = False,
    include_deleted: bool = False,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    List synced messages for the current user.
    
    Filters:
        - account_id: Filter by connected account
        - is_unread: Filter unread only (is_read = false in Argus state)
        - is_starred: Filter starred only (Argus starred)
        - scope_id: Filter by scope
        - sphere_id: Filter by sphere
        - label: Filter by Gmail label
        - search: Search in subject/snippet
        - mailbox: 'inbox' (received), 'sent', or 'all' (default)
        - include_archived: Include soft-archived messages
        - include_deleted: Include soft-deleted messages
    """
    # Build query
    conditions = ["m.user_id = %(user_id)s"]
    params = {"user_id": user.user_id, "limit": limit, "offset": offset}
    
    if account_id:
        conditions.append("m.connected_account_id = %(account_id)s")
        params["account_id"] = account_id
    
    # Filter by Argus state (not Gmail state)
    if is_unread is not None:
        conditions.append("m.is_read = %(is_read)s")
        params["is_read"] = not is_unread
    
    if is_starred is not None:
        conditions.append("m.is_starred = %(is_starred)s")
        params["is_starred"] = is_starred
    
    if scope_id:
        conditions.append("m.scope_id = %(scope_id)s")
        params["scope_id"] = scope_id
    
    if sphere_id:
        conditions.append("m.sphere_id = %(sphere_id)s")
        params["sphere_id"] = sphere_id
    
    if label:
        conditions.append("%(label)s = ANY(m.gmail_labels)")
        params["label"] = label
    
    if search:
        conditions.append("(m.subject ILIKE %(search)s OR m.snippet ILIKE %(search)s)")
        params["search"] = f"%{search}%"
    
    # Mailbox filter (inbox = received, sent = sent by user)
    if mailbox == 'inbox':
        conditions.append("m.gmail_is_sent = false")
    elif mailbox == 'sent':
        conditions.append("m.gmail_is_sent = true")
    # 'all' or None shows everything
    
    # Exclude Gmail trash and spam by default
    conditions.append("m.gmail_is_trash = false")
    conditions.append("m.gmail_is_spam = false")
    
    # Soft delete/archive filtering
    if not include_archived:
        conditions.append("m.archived_at IS NULL")
    if not include_deleted:
        conditions.append("m.deleted_at IS NULL")
    
    where_clause = " AND ".join(conditions)
    
    # Get messages
    messages = await run_sql(
        conn,
        f"""
        SELECT 
            m.message_id, m.scope_id, m.thread_id, m.subject, m.snippet,
            m.from_email, m.from_name, m.to_emails, m.to_names,
            m.is_read, m.is_starred, m.is_pinned, m.priority,
            m.sphere_id,
            m.gmail_labels, m.gmail_is_important, m.gmail_is_draft, m.gmail_is_sent,
            m.gmail_internal_date, m.last_synced_at,
            m.argus_status, m.archived_at, m.deleted_at,
            m.connected_account_id,
            m.draft_response, m.draft_response_created_at, m.draft_response_source,
            ca.email as account_email
        FROM messages m
        LEFT JOIN connected_accounts ca ON m.connected_account_id = ca.account_id
        WHERE {where_clause}
        ORDER BY m.gmail_internal_date DESC NULLS LAST
        LIMIT %(limit)s OFFSET %(offset)s
        """,
        params
    )
    
    # Get total count
    count_result = await run_sql(
        conn,
        f"SELECT COUNT(*) as total FROM messages m WHERE {where_clause}",
        params
    )
    total = count_result[0]["total"] if count_result else 0
    
    return {
        "messages": messages,
        "total": total,
        "limit": limit,
        "offset": offset,
    }


@router.get("/stats")
async def get_message_stats(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get message statistics for the current user.
    Excludes archived and deleted messages by default.
    """
    stats = await run_sql(
        conn,
        """
        SELECT 
            COUNT(*) as total,
            COUNT(*) FILTER (WHERE is_read = false) as unread,
            COUNT(*) FILTER (WHERE is_starred = true) as starred,
            COUNT(*) FILTER (WHERE gmail_is_important = true) as important,
            COUNT(*) FILTER (WHERE gmail_is_sent = true) as sent,
            COUNT(*) FILTER (WHERE gmail_is_draft = true) as drafts,
            COUNT(*) FILTER (WHERE scope_id = '_unclassified') as unclassified,
            COUNT(*) FILTER (WHERE needs_response = true) as needs_response
        FROM messages
        WHERE user_id = %(user_id)s 
          AND gmail_is_trash = false 
          AND gmail_is_spam = false
          AND deleted_at IS NULL
          AND archived_at IS NULL
        """,
        {"user_id": user.user_id}
    )
    
    return stats[0] if stats else {
        "total": 0, "unread": 0, "starred": 0, 
        "important": 0, "sent": 0, "drafts": 0,
        "unclassified": 0, "needs_response": 0
    }


@router.get("/{message_id}")
async def get_message(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get a single message by ID with full body.
    """
    result = await run_sql(
        conn,
        """
        SELECT 
            m.*,
            ca.email as account_email
        FROM messages m
        LEFT JOIN connected_accounts ca ON m.connected_account_id = ca.account_id
        WHERE m.message_id = %(message_id)s AND m.user_id = %(user_id)s
        """,
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found")
    
    return result[0]


@router.get("/{message_id}/thread")
async def get_message_thread(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get all messages in the same thread as this message.
    Returns messages ordered by date (oldest first) for conversation view.
    """
    # First get the thread_id for this message
    msg = await run_sql(
        conn,
        "SELECT thread_id FROM messages WHERE message_id = %(message_id)s AND user_id = %(user_id)s",
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not msg:
        raise HTTPException(status_code=404, detail="Message not found")
    
    thread_id = msg[0].get("thread_id")
    
    if not thread_id:
        # No thread_id, return just this message
        single = await run_sql(
            conn,
            """
            SELECT m.*, ca.email as account_email
            FROM messages m
            LEFT JOIN connected_accounts ca ON m.connected_account_id = ca.account_id
            WHERE m.message_id = %(message_id)s AND m.user_id = %(user_id)s
            """,
            {"message_id": message_id, "user_id": user.user_id}
        )
        return {"thread_id": None, "messages": single, "count": 1}
    
    # Get all messages with this thread_id
    thread_messages = await run_sql(
        conn,
        """
        SELECT 
            m.*,
            ca.email as account_email
        FROM messages m
        LEFT JOIN connected_accounts ca ON m.connected_account_id = ca.account_id
        WHERE m.thread_id = %(thread_id)s AND m.user_id = %(user_id)s
        ORDER BY m.gmail_internal_date ASC
        """,
        {"thread_id": thread_id, "user_id": user.user_id}
    )
    
    return {
        "thread_id": thread_id,
        "messages": thread_messages,
        "count": len(thread_messages)
    }


class MessageClassifyRequest(BaseModel):
    """Request to classify a message with scope and/or sphere."""
    scope_id: Optional[str] = None
    sphere_id: Optional[str] = None
    reason: Optional[str] = None  # Why this classification was made


@router.patch("/{message_id}")
async def update_message(
    message_id: str,
    body: MessageUpdateRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Update message properties (local Argus state only - doesn't sync to Gmail yet).
    
    Note: scope_id is part of the partition key. To change scope_id, use the
    POST /messages/{message_id}/reclassify endpoint instead.
    """
    # Build update query
    updates = ["updated_at = NOW()"]
    params = {"message_id": message_id, "user_id": user.user_id}
    
    if body.is_read is not None:
        updates.append("is_read = %(is_read)s")
        params["is_read"] = body.is_read
    
    if body.is_starred is not None:
        updates.append("is_starred = %(is_starred)s")
        params["is_starred"] = body.is_starred
    
    if body.sphere_id is not None:
        updates.append("sphere_id = %(sphere_id)s")
        params["sphere_id"] = body.sphere_id if body.sphere_id else None
    
    # Note: scope_id cannot be updated directly as it's part of the partition key
    # Use the /reclassify endpoint instead
    if body.scope_id is not None:
        raise HTTPException(
            status_code=400, 
            detail="scope_id cannot be updated directly. Use POST /messages/{id}/reclassify"
        )
    
    if len(updates) == 1:  # Only updated_at
        raise HTTPException(status_code=400, detail="No updates provided")
    
    set_clause = ", ".join(updates)
    
    result = await run_sql(
        conn,
        f"""
        UPDATE messages 
        SET {set_clause}
        WHERE message_id = %(message_id)s AND user_id = %(user_id)s
        RETURNING message_id, scope_id
        """,
        params
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found")
    
    return {"success": True, "message_id": message_id}


@router.post("/{message_id}/classify")
async def classify_message(
    message_id: str,
    body: MessageClassifyRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Classify a message with scope and/or sphere.
    
    - Records the classification in entity_history for full audit trail
    - Tracks whether it was done by user vs AI
    - Since scope_id is part of the partition key, scope changes require delete + re-insert
    
    This is the main endpoint for human classification of messages.
    """
    import json
    
    if not body.scope_id and not body.sphere_id:
        raise HTTPException(status_code=400, detail="Must provide scope_id or sphere_id")
    
    # Get existing message
    existing = await run_sql(
        conn,
        "SELECT * FROM messages WHERE message_id = %(message_id)s AND user_id = %(user_id)s",
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not existing:
        raise HTTPException(status_code=404, detail="Message not found")
    
    msg = existing[0]
    old_scope_id = msg["scope_id"]
    old_sphere_id = msg.get("sphere_id")
    new_scope_id = body.scope_id or old_scope_id
    new_sphere_id = body.sphere_id if body.sphere_id is not None else old_sphere_id
    
    now = datetime.utcnow()
    changes_made = []
    
    # Check if scope is changing (requires partition move)
    scope_changed = new_scope_id != old_scope_id
    sphere_changed = new_sphere_id != old_sphere_id
    
    if not scope_changed and not sphere_changed:
        return {
            "success": True,
            "message_id": message_id,
            "changed": False,
            "message": "No changes - already classified with these values"
        }
    
    from backend.services import changelog_service
    
    # Build changes list for changelog
    changes = []
    if scope_changed:
        changes.append({"field": "scope_id", "from": old_scope_id, "to": new_scope_id})
        changes_made.append(f"scope: {old_scope_id} → {new_scope_id}")
    if sphere_changed:
        changes.append({"field": "sphere_id", "from": old_sphere_id, "to": new_sphere_id})
    
    # If scope changed, we need to move the row to a new partition
    if scope_changed:
        # Delete from old partition
        await run_sql(
            conn,
            """
            DELETE FROM messages 
            WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND scope_id = %(old_scope_id)s
            """,
            {"message_id": message_id, "user_id": user.user_id, "old_scope_id": old_scope_id}
        )
        
        # Update message with new values
        msg["scope_id"] = new_scope_id
        msg["sphere_id"] = new_sphere_id
        msg["classification_source"] = "user"
        msg["classified_at"] = now
        msg["classified_by"] = str(user.user_id)
        msg["updated_at"] = now
        
        # Convert any dict/list values to JSON strings for JSONB columns
        from psycopg2.extras import Json
        jsonb_columns = ['gmail_raw_headers', 'ai_action_items', 'ai_key_dates', 'ai_entities', 'tags']
        for col in jsonb_columns:
            if col in msg and msg[col] is not None and isinstance(msg[col], (dict, list)):
                msg[col] = Json(msg[col])
        
        # Build insert columns/values dynamically
        columns = list(msg.keys())
        placeholders = [f"%({col})s" for col in columns]
        
        await run_sql(
            conn,
            f"""
            INSERT INTO messages ({', '.join(columns)})
            VALUES ({', '.join(placeholders)})
            """,
            msg
        )
    else:
        # Only sphere changed - simple update
        await run_sql(
            conn,
            """
            UPDATE messages SET
                sphere_id = %(sphere_id)s,
                classification_source = 'user',
                classified_at = %(now)s,
                classified_by = %(classified_by)s,
                updated_at = %(now)s
            WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s
            """,
            {
                "message_id": message_id,
                "user_id": user.user_id,
                "scope_id": old_scope_id,
                "sphere_id": new_sphere_id,
                "now": now,
                "classified_by": str(user.user_id),
            }
        )
    
    # Log to unified changelog (non-blocking)
    if changes:
        try:
            await changelog_service.log_change(
                conn=conn,
                user_id=user.user_id,
                entity_type="message",
                entity_id=message_id,
                change_source="manual",
                changes=changes,
                reasoning=body.reason,
            )
        except Exception as e:
            print(f"[messages] Warning: Failed to log changelog: {e}")
    
    return {
        "success": True,
        "message_id": message_id,
        "changed": True,
        "old_scope_id": old_scope_id,
        "new_scope_id": new_scope_id,
        "old_sphere_id": old_sphere_id,
        "new_sphere_id": new_sphere_id,
        "classification_source": "user",
        "changes": changes_made,
    }


@router.delete("/{message_id}")
async def delete_message(
    message_id: str,
    hard_delete: bool = Query(False, description="Permanently delete instead of soft delete"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete a message from Argus.
    
    By default, this is a soft delete (sets deleted_at timestamp).
    Gmail is not affected - it serves as the archive.
    
    Pass hard_delete=true to permanently remove from database.
    """
    if hard_delete:
        result = await run_sql(
            conn,
            """
            DELETE FROM messages 
            WHERE message_id = %(message_id)s AND user_id = %(user_id)s
            RETURNING message_id
            """,
            {"message_id": message_id, "user_id": user.user_id}
        )
    else:
        result = await run_sql(
            conn,
            """
            UPDATE messages 
            SET deleted_at = NOW(), argus_status = 'deleted', updated_at = NOW()
            WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND deleted_at IS NULL
            RETURNING message_id
            """,
            {"message_id": message_id, "user_id": user.user_id}
        )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found")
    
    return {"success": True, "message_id": message_id, "hard_delete": hard_delete}


@router.post("/{message_id}/restore")
async def restore_message(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Restore a soft-deleted message.
    """
    result = await run_sql(
        conn,
        """
        UPDATE messages 
        SET deleted_at = NULL, argus_status = 'inbox', updated_at = NOW()
        WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND deleted_at IS NOT NULL
        RETURNING message_id
        """,
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found or not deleted")
    
    return {"success": True, "message_id": message_id, "restored": True}


@router.post("/{message_id}/archive")
async def archive_message(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Archive a message (soft archive - can be restored).
    """
    result = await run_sql(
        conn,
        """
        UPDATE messages 
        SET archived_at = NOW(), argus_status = 'archived', updated_at = NOW()
        WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND archived_at IS NULL
        RETURNING message_id
        """,
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found or already archived")
    
    return {"success": True, "message_id": message_id, "archived": True}


@router.post("/{message_id}/unarchive")
async def unarchive_message(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Unarchive a message.
    """
    result = await run_sql(
        conn,
        """
        UPDATE messages 
        SET archived_at = NULL, argus_status = 'inbox', updated_at = NOW()
        WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND archived_at IS NOT NULL
        RETURNING message_id
        """,
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Message not found or not archived")
    
    return {"success": True, "message_id": message_id, "unarchived": True}


@router.delete("")
async def delete_all_messages(
    account_id: Optional[int] = None,
    hard_delete: bool = Query(False, description="Permanently delete instead of soft delete"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Delete all messages for the user (or for a specific account).
    
    By default, this is a soft delete. Pass hard_delete=true for permanent deletion.
    Use with caution!
    """
    conditions = ["user_id = %(user_id)s"]
    params = {"user_id": user.user_id}
    
    if account_id:
        conditions.append("connected_account_id = %(account_id)s")
        params["account_id"] = account_id
    
    where_clause = " AND ".join(conditions)
    
    if hard_delete:
        result = await run_sql(
            conn,
            f"DELETE FROM messages WHERE {where_clause}",
            params
        )
    else:
        result = await run_sql(
            conn,
            f"""
            UPDATE messages 
            SET deleted_at = NOW(), argus_status = 'deleted', updated_at = NOW()
            WHERE {where_clause} AND deleted_at IS NULL
            """,
            params
        )
    
    return {"success": True, "message": "Messages deleted", "hard_delete": hard_delete}


@router.get("/{message_id}/history")
async def get_message_history(
    message_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get the classification/change history for a message.
    Shows all changes made, by whom (user or AI), and when.
    """
    from backend.services import changelog_service
    
    try:
        history = await changelog_service.get_changelog(
            conn=conn,
            user_id=user.user_id,
            entity_type="message",
            entity_id=message_id,
        )
    except Exception as e:
        print(f"[messages] Warning: Failed to get changelog: {e}")
        history = []
    
    return {
        "message_id": message_id,
        "history": history or [],
    }


@router.get("/classification/options")
async def get_classification_options(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Get available scopes and spheres for classifying messages.
    Returns the user's sphere/scope hierarchy.
    """
    # Get spheres
    spheres = await run_sql(
        conn,
        """
        SELECT s.sphere_id, s.name, s.description, s.color, s.icon
        FROM spheres s
        JOIN sphere_members sm ON s.sphere_id = sm.sphere_id
        WHERE sm.user_id = %(user_id)s
        ORDER BY s.name
        """,
        {"user_id": user.user_id}
    )
    
    # Get scopes with their parent sphere
    scopes = await run_sql(
        conn,
        """
        SELECT 
            sc.scope_id, sc.sphere_id, sc.name, sc.full_name, 
            sc.description, sc.color, sc.icon,
            sp.name as sphere_name, sp.color as sphere_color
        FROM scopes sc
        JOIN spheres sp ON sc.sphere_id = sp.sphere_id
        JOIN sphere_members sm ON sp.sphere_id = sm.sphere_id
        WHERE sm.user_id = %(user_id)s
        ORDER BY sp.name, sc.name
        """,
        {"user_id": user.user_id}
    )
    
    # Group scopes by sphere for easier frontend rendering
    scopes_by_sphere = {}
    for scope in (scopes or []):
        sphere_id = scope["sphere_id"]
        if sphere_id not in scopes_by_sphere:
            scopes_by_sphere[sphere_id] = []
        scopes_by_sphere[sphere_id].append(scope)
    
    return {
        "spheres": spheres or [],
        "scopes": scopes or [],
        "scopes_by_sphere": scopes_by_sphere,
    }


# =============================================================================
# GMAIL DRAFT CREATION (from AI draft response)
# =============================================================================

class CreateGmailDraftRequest(BaseModel):
    subject: Optional[str] = None
    body: str
    
    class Config:
        extra = "allow"


@router.post("/{message_id}/create-gmail-draft")
async def create_gmail_draft_from_message(
    message_id: str,
    request: CreateGmailDraftRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Create a draft email in Gmail from an AI-generated draft response.
    
    The draft will be created as a reply to the original message's thread.
    Returns a URL that opens Gmail with the draft ready to review/send.
    """
    from backend.services.gmail_sync import create_gmail_draft
    
    # Get the original message to find sender and thread info
    message = await run_sql(
        conn,
        """
        SELECT 
            m.message_id, m.thread_id, m.sender_email, m.subject,
            m.in_reply_to, m.references as gmail_references,
            ca.access_token, ca.refresh_token, ca.account_email
        FROM messages m
        JOIN connected_accounts ca ON m.account_id = ca.account_id
        WHERE m.message_id = %(message_id)s
        AND m.user_id = %(user_id)s
        """,
        {"message_id": message_id, "user_id": user.user_id}
    )
    
    if not message:
        raise HTTPException(status_code=404, detail="Message not found")
    
    msg = message[0]
    
    # Validate we have Gmail credentials
    if not msg.get("access_token"):
        raise HTTPException(
            status_code=400, 
            detail="No Gmail account connected for this message"
        )
    
    # Use provided subject or construct reply subject
    subject = request.subject
    if not subject:
        original_subject = msg.get("subject", "")
        subject = f"Re: {original_subject}" if not original_subject.startswith("Re:") else original_subject
    
    try:
        # Create the draft in Gmail
        result = await create_gmail_draft(
            access_token=msg["access_token"],
            refresh_token=msg["refresh_token"],
            to_email=msg["sender_email"],
            subject=subject,
            body=request.body,
            thread_id=msg.get("thread_id"),
            in_reply_to_message_id=msg.get("in_reply_to"),
        )
        
        return {
            "success": True,
            "draft_id": result["draft_id"],
            "thread_id": result["thread_id"],
            "gmail_url": result["gmail_url"],
            "message": "Draft created in Gmail"
        }
        
    except Exception as e:
        logger.error(f"Failed to create Gmail draft: {e}")
        raise HTTPException(
            status_code=500,
            detail=f"Failed to create Gmail draft: {str(e)}"
        )
