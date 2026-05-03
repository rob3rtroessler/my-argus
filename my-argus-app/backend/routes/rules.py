"""
Classification Rules API Routes

CRUD operations for email classification rules.
Rules are applied during email sync to auto-classify incoming messages.
"""

import uuid
import logging
from typing import Optional, List
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql, run_sql_insert

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/rules", tags=["rules"])


# ============================================
# REQUEST/RESPONSE MODELS
# ============================================

class CreateRuleRequest(BaseModel):
    name: str
    description: Optional[str] = None
    priority: int = 100
    is_active: bool = True
    
    # Match conditions
    match_from_email: Optional[str] = None
    match_from_domain: Optional[str] = None
    match_to_email: Optional[str] = None
    match_subject_contains: Optional[str] = None
    match_subject_regex: Optional[str] = None
    match_body_contains: Optional[str] = None
    match_has_attachment: Optional[bool] = None
    match_gmail_label: Optional[str] = None
    
    # Classification
    assign_scope_id: str
    assign_sphere_id: Optional[str] = None


class UpdateRuleRequest(BaseModel):
    name: Optional[str] = None
    description: Optional[str] = None
    priority: Optional[int] = None
    is_active: Optional[bool] = None
    
    match_from_email: Optional[str] = None
    match_from_domain: Optional[str] = None
    match_to_email: Optional[str] = None
    match_subject_contains: Optional[str] = None
    match_subject_regex: Optional[str] = None
    match_body_contains: Optional[str] = None
    match_has_attachment: Optional[bool] = None
    match_gmail_label: Optional[str] = None
    
    assign_scope_id: Optional[str] = None
    assign_sphere_id: Optional[str] = None


# ============================================
# HELPER
# ============================================

async def _get_user_id(conn, user: User) -> int:
    """Get user_id from the authenticated user."""
    return user.user_id


# ============================================
# CRUD ENDPOINTS
# ============================================

@router.get("")
async def list_rules(
    active_only: bool = Query(False, description="Only return active rules"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """List all classification rules for the current user."""
    user_id = await _get_user_id(conn, user)
    
    sql = """
        SELECT 
            r.*,
            s.name as scope_name,
            s.full_name as scope_full_name,
            sp.name as sphere_name
        FROM classification_rules r
        LEFT JOIN scopes s ON r.assign_scope_id = s.scope_id
        LEFT JOIN spheres sp ON r.assign_sphere_id = sp.sphere_id
        WHERE r.user_id = %(user_id)s
    """
    if active_only:
        sql += " AND r.is_active = true"
    sql += " ORDER BY r.priority ASC, r.created_at ASC"
    
    rows = await run_sql(conn, sql, {"user_id": user_id})
    
    return [
        {
            "id": row["rule_id"],
            "rule_id": row["rule_id"],
            "name": row["name"],
            "description": row["description"],
            "priority": row["priority"],
            "isActive": row["is_active"],
            "matchFromEmail": row["match_from_email"],
            "matchFromDomain": row["match_from_domain"],
            "matchToEmail": row["match_to_email"],
            "matchSubjectContains": row["match_subject_contains"],
            "matchSubjectRegex": row["match_subject_regex"],
            "matchBodyContains": row["match_body_contains"],
            "matchHasAttachment": row["match_has_attachment"],
            "matchGmailLabel": row["match_gmail_label"],
            "assignScopeId": row["assign_scope_id"],
            "assignSphereId": row["assign_sphere_id"],
            "scopeName": row["scope_name"],
            "scopeFullName": row["scope_full_name"],
            "sphereName": row["sphere_name"],
            "timesApplied": row["times_applied"],
            "lastAppliedAt": row["last_applied_at"],
            "createdAt": row["created_at"],
            "updatedAt": row["updated_at"],
        }
        for row in rows
    ]


@router.get("/{rule_id}")
async def get_rule(
    rule_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Get a single rule by ID."""
    user_id = await _get_user_id(conn, user)
    
    rows = await run_sql(
        conn,
        """
        SELECT 
            r.*,
            s.name as scope_name,
            s.full_name as scope_full_name,
            sp.name as sphere_name
        FROM classification_rules r
        LEFT JOIN scopes s ON r.assign_scope_id = s.scope_id
        LEFT JOIN spheres sp ON r.assign_sphere_id = sp.sphere_id
        WHERE r.rule_id = %(rule_id)s AND r.user_id = %(user_id)s
        """,
        {"rule_id": rule_id, "user_id": user_id}
    )
    
    if not rows:
        raise HTTPException(404, f"Rule {rule_id} not found")
    
    row = rows[0]
    return {
        "id": row["rule_id"],
        "rule_id": row["rule_id"],
        "name": row["name"],
        "description": row["description"],
        "priority": row["priority"],
        "isActive": row["is_active"],
        "matchFromEmail": row["match_from_email"],
        "matchFromDomain": row["match_from_domain"],
        "matchToEmail": row["match_to_email"],
        "matchSubjectContains": row["match_subject_contains"],
        "matchSubjectRegex": row["match_subject_regex"],
        "matchBodyContains": row["match_body_contains"],
        "matchHasAttachment": row["match_has_attachment"],
        "matchGmailLabel": row["match_gmail_label"],
        "assignScopeId": row["assign_scope_id"],
        "assignSphereId": row["assign_sphere_id"],
        "scopeName": row["scope_name"],
        "scopeFullName": row["scope_full_name"],
        "sphereName": row["sphere_name"],
        "timesApplied": row["times_applied"],
        "lastAppliedAt": row["last_applied_at"],
        "createdAt": row["created_at"],
        "updatedAt": row["updated_at"],
    }


@router.post("")
async def create_rule(
    request: CreateRuleRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Create a new classification rule."""
    user_id = await _get_user_id(conn, user)
    
    rule_id = f"rule_{uuid.uuid4().hex[:8]}"
    
    await run_sql(
        conn,
        """
        INSERT INTO classification_rules (
            rule_id, user_id, name, description, priority, is_active,
            match_from_email, match_from_domain, match_to_email,
            match_subject_contains, match_subject_regex, match_body_contains,
            match_has_attachment, match_gmail_label,
            assign_scope_id, assign_sphere_id
        ) VALUES (
            %(rule_id)s, %(user_id)s, %(name)s, %(description)s, %(priority)s, %(is_active)s,
            %(match_from_email)s, %(match_from_domain)s, %(match_to_email)s,
            %(match_subject_contains)s, %(match_subject_regex)s, %(match_body_contains)s,
            %(match_has_attachment)s, %(match_gmail_label)s,
            %(assign_scope_id)s, %(assign_sphere_id)s
        )
        """,
        {
            "rule_id": rule_id,
            "user_id": user_id,
            "name": request.name,
            "description": request.description,
            "priority": request.priority,
            "is_active": request.is_active,
            "match_from_email": request.match_from_email,
            "match_from_domain": request.match_from_domain,
            "match_to_email": request.match_to_email,
            "match_subject_contains": request.match_subject_contains,
            "match_subject_regex": request.match_subject_regex,
            "match_body_contains": request.match_body_contains,
            "match_has_attachment": request.match_has_attachment,
            "match_gmail_label": request.match_gmail_label,
            "assign_scope_id": request.assign_scope_id,
            "assign_sphere_id": request.assign_sphere_id,
        }
    )
    
    return await get_rule(rule_id, user, conn)


@router.patch("/{rule_id}")
async def update_rule(
    rule_id: str,
    request: UpdateRuleRequest,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Update an existing rule."""
    user_id = await _get_user_id(conn, user)
    
    # Verify rule exists
    existing = await run_sql(
        conn,
        "SELECT rule_id FROM classification_rules WHERE rule_id = %(rule_id)s AND user_id = %(user_id)s",
        {"rule_id": rule_id, "user_id": user_id}
    )
    if not existing:
        raise HTTPException(404, f"Rule {rule_id} not found")
    
    # Build dynamic update
    updates = []
    params = {"rule_id": rule_id}
    
    field_map = {
        "name": "name",
        "description": "description",
        "priority": "priority",
        "is_active": "isActive",
        "match_from_email": "matchFromEmail",
        "match_from_domain": "matchFromDomain",
        "match_to_email": "matchToEmail",
        "match_subject_contains": "matchSubjectContains",
        "match_subject_regex": "matchSubjectRegex",
        "match_body_contains": "matchBodyContains",
        "match_has_attachment": "matchHasAttachment",
        "match_gmail_label": "matchGmailLabel",
        "assign_scope_id": "assignScopeId",
        "assign_sphere_id": "assignSphereId",
    }
    
    for db_field, req_field in field_map.items():
        value = getattr(request, req_field.replace("match", "match_").replace("assign", "assign_").replace("is_", "is_") if "match" in req_field or "assign" in req_field or req_field.startswith("is") else req_field, None)
        # Use the original pydantic field name
        if hasattr(request, db_field.replace("_", "")):
            value = getattr(request, db_field.replace("_", ""), None)
        
    # Simpler approach - check each field explicitly
    if request.name is not None:
        updates.append("name = %(name)s")
        params["name"] = request.name
    if request.description is not None:
        updates.append("description = %(description)s")
        params["description"] = request.description
    if request.priority is not None:
        updates.append("priority = %(priority)s")
        params["priority"] = request.priority
    if request.is_active is not None:
        updates.append("is_active = %(is_active)s")
        params["is_active"] = request.is_active
    if request.match_from_email is not None:
        updates.append("match_from_email = %(match_from_email)s")
        params["match_from_email"] = request.match_from_email or None
    if request.match_from_domain is not None:
        updates.append("match_from_domain = %(match_from_domain)s")
        params["match_from_domain"] = request.match_from_domain or None
    if request.match_to_email is not None:
        updates.append("match_to_email = %(match_to_email)s")
        params["match_to_email"] = request.match_to_email or None
    if request.match_subject_contains is not None:
        updates.append("match_subject_contains = %(match_subject_contains)s")
        params["match_subject_contains"] = request.match_subject_contains or None
    if request.match_subject_regex is not None:
        updates.append("match_subject_regex = %(match_subject_regex)s")
        params["match_subject_regex"] = request.match_subject_regex or None
    if request.match_body_contains is not None:
        updates.append("match_body_contains = %(match_body_contains)s")
        params["match_body_contains"] = request.match_body_contains or None
    if request.match_has_attachment is not None:
        updates.append("match_has_attachment = %(match_has_attachment)s")
        params["match_has_attachment"] = request.match_has_attachment
    if request.match_gmail_label is not None:
        updates.append("match_gmail_label = %(match_gmail_label)s")
        params["match_gmail_label"] = request.match_gmail_label or None
    if request.assign_scope_id is not None:
        updates.append("assign_scope_id = %(assign_scope_id)s")
        params["assign_scope_id"] = request.assign_scope_id
    if request.assign_sphere_id is not None:
        updates.append("assign_sphere_id = %(assign_sphere_id)s")
        params["assign_sphere_id"] = request.assign_sphere_id or None
    
    if not updates:
        raise HTTPException(400, "No updates provided")
    
    updates.append("updated_at = CURRENT_TIMESTAMP")
    
    await run_sql(
        conn,
        f"UPDATE classification_rules SET {', '.join(updates)} WHERE rule_id = %(rule_id)s",
        params
    )
    
    return await get_rule(rule_id, user, conn)


@router.delete("/{rule_id}")
async def delete_rule(
    rule_id: str,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """Delete a classification rule."""
    user_id = await _get_user_id(conn, user)
    
    result = await run_sql(
        conn,
        "DELETE FROM classification_rules WHERE rule_id = %(rule_id)s AND user_id = %(user_id)s RETURNING rule_id",
        {"rule_id": rule_id, "user_id": user_id}
    )
    
    if not result:
        raise HTTPException(404, f"Rule {rule_id} not found")
    
    return {"success": True, "rule_id": rule_id}


# ============================================
# RULE APPLICATION ENDPOINTS
# ============================================

@router.post("/apply")
async def apply_rules_to_messages(
    message_ids: Optional[List[str]] = None,
    apply_to_unclassified_only: bool = Query(True, description="Only apply to unclassified messages"),
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Apply classification rules to messages.
    
    If message_ids is provided, applies to those specific messages.
    Otherwise, applies to all unclassified messages (or all if apply_to_unclassified_only=False).
    """
    user_id = await _get_user_id(conn, user)
    
    # Get active rules ordered by priority
    rules = await run_sql(
        conn,
        """
        SELECT * FROM classification_rules 
        WHERE user_id = %(user_id)s AND is_active = true
        ORDER BY priority ASC, created_at ASC
        """,
        {"user_id": user_id}
    )
    
    if not rules:
        return {"applied": 0, "message": "No active rules found"}
    
    # Get messages to process
    if message_ids:
        messages_sql = """
            SELECT message_id, from_email, subject, body_text, gmail_labels, scope_id
            FROM messages
            WHERE user_id = %(user_id)s AND message_id = ANY(%(message_ids)s)
        """
        params = {"user_id": user_id, "message_ids": message_ids}
    else:
        messages_sql = """
            SELECT message_id, from_email, subject, body_text, gmail_labels, scope_id
            FROM messages
            WHERE user_id = %(user_id)s
        """
        if apply_to_unclassified_only:
            messages_sql += " AND scope_id = '_unclassified'"
        params = {"user_id": user_id}
    
    messages = await run_sql(conn, messages_sql, params)
    logger.info(f"[Rules Apply] Found {len(messages)} messages to check against {len(rules)} rules")
    
    applied_count = 0
    results = []
    
    for msg in messages:
        # Check each rule in priority order
        for rule in rules:
            logger.debug(f"[Rules Apply] Checking message {msg['message_id']} from '{msg.get('from_email')}' against rule '{rule['name']}' (match_from_email='{rule.get('match_from_email')}')")
            if _message_matches_rule(msg, rule):
                logger.info(f"[Rules Apply] Message {msg['message_id']} matched rule '{rule['name']}'!")
                old_scope_id = msg["scope_id"]
                new_scope_id = rule["assign_scope_id"]
                
                # scope_id is part of partition key - must DELETE + INSERT to move partitions
                if old_scope_id != new_scope_id:
                    # Get full message data first
                    full_msg = await run_sql(
                        conn,
                        "SELECT * FROM messages WHERE message_id = %(msg_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s",
                        {"msg_id": msg["message_id"], "user_id": user_id, "scope_id": old_scope_id}
                    )
                    
                    if full_msg:
                        full_msg = dict(full_msg[0])
                        
                        # Delete from old partition
                        await run_sql(
                            conn,
                            "DELETE FROM messages WHERE message_id = %(msg_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s",
                            {"msg_id": msg["message_id"], "user_id": user_id, "scope_id": old_scope_id}
                        )
                        
                        # Update classification fields
                        full_msg["scope_id"] = new_scope_id
                        full_msg["sphere_id"] = rule["assign_sphere_id"]
                        full_msg["classification_source"] = "rule"
                        full_msg["classified_by"] = rule["rule_id"]
                        
                        # Handle JSONB columns
                        from psycopg2.extras import Json
                        jsonb_columns = ['gmail_raw_headers', 'ai_action_items', 'ai_key_dates', 'ai_entities', 'tags']
                        for col in jsonb_columns:
                            if col in full_msg and full_msg[col] is not None and isinstance(full_msg[col], (dict, list)):
                                full_msg[col] = Json(full_msg[col])
                        
                        # Build insert
                        columns = list(full_msg.keys())
                        placeholders = [f"%({col})s" for col in columns]
                        
                        await run_sql(
                            conn,
                            f"""
                            INSERT INTO messages ({', '.join(columns)})
                            VALUES ({', '.join(placeholders)})
                            """,
                            full_msg
                        )
                        
                        # Record classification change in unified changelog (non-blocking)
                        try:
                            from backend.services import changelog_service
                            
                            changes = [
                                {"field": "scope_id", "from": old_scope_id, "to": new_scope_id},
                            ]
                            if rule["assign_sphere_id"]:
                                changes.append({"field": "sphere_id", "from": None, "to": rule["assign_sphere_id"]})
                            
                            await changelog_service.log_change(
                                conn=conn,
                                user_id=user_id,
                                entity_type="message",
                                entity_id=msg["message_id"],
                                change_source="rule",
                                changes=changes,
                                reasoning=f"Applied rule: {rule['name']}",
                            )
                        except Exception as e:
                            logger.warning(f"[rules] Failed to log changelog: {e}")
                        
                        applied_count += 1
                else:
                    # Same scope - just update sphere_id (no history needed, sphere-only changes not tracked)
                    await run_sql(
                        conn,
                        """
                        UPDATE messages SET
                            sphere_id = %(sphere_id)s,
                            classification_source = 'rule',
                            classified_at = CURRENT_TIMESTAMP,
                            classified_by = %(rule_id)s,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE message_id = %(message_id)s AND user_id = %(user_id)s AND scope_id = %(scope_id)s
                        """,
                        {
                            "message_id": msg["message_id"],
                            "user_id": user_id,
                            "scope_id": old_scope_id,
                            "sphere_id": rule["assign_sphere_id"],
                            "rule_id": rule["rule_id"],
                        }
                    )
                    # No history for sphere-only changes (scope is the primary classification unit)
                    applied_count += 1
                
                # Update rule stats
                await run_sql(
                    conn,
                    """
                    UPDATE classification_rules SET
                        times_applied = times_applied + 1,
                        last_applied_at = CURRENT_TIMESTAMP
                    WHERE rule_id = %(rule_id)s
                    """,
                    {"rule_id": rule["rule_id"]}
                )
                
                results.append({
                    "message_id": msg["message_id"],
                    "rule_id": rule["rule_id"],
                    "rule_name": rule["name"],
                    "assigned_scope_id": rule["assign_scope_id"],
                })
                break  # First matching rule wins
    
    return {
        "applied": applied_count,
        "total_messages": len(messages),
        "total_rules": len(rules),
        "results": results[:50],  # Limit results in response
    }


def _message_matches_rule(message: dict, rule: dict) -> bool:
    """Check if a message matches all conditions of a rule."""
    
    from_email = (message.get("from_email") or "").lower()
    subject = (message.get("subject") or "").lower()
    body = (message.get("body_text") or "").lower()
    gmail_labels = message.get("gmail_labels") or []
    
    # All specified conditions must match (AND logic)
    if rule["match_from_email"]:
        if from_email != rule["match_from_email"].lower():
            return False
    
    if rule["match_from_domain"]:
        domain = rule["match_from_domain"].lower()
        if not from_email.endswith("@" + domain):
            return False
    
    if rule["match_subject_contains"]:
        if rule["match_subject_contains"].lower() not in subject:
            return False
    
    if rule["match_subject_regex"]:
        import re
        if not re.search(rule["match_subject_regex"], message.get("subject") or "", re.IGNORECASE):
            return False
    
    if rule["match_body_contains"]:
        if rule["match_body_contains"].lower() not in body:
            return False
    
    if rule["match_gmail_label"]:
        if rule["match_gmail_label"] not in gmail_labels:
            return False
    
    return True
