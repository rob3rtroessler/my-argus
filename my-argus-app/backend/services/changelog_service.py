"""
Changelog Service - Unified change logging for bronze_entity_changelog

Provides consistent methods for logging changes from:
- Manual user actions
- Rule-based automation
- Argus AI decisions

All changes go to bronze_entity_changelog with the same structure,
enabling learning from human feedback and full audit trail.
"""

import json
import logging
from typing import Any, Dict, List, Optional
from psycopg2.extras import Json as PgJson

logger = logging.getLogger(__name__)


async def log_change(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    change_source: str,
    changes: List[Dict[str, Any]],
    reasoning: Optional[str] = None,
    decision_id: Optional[str] = None,
    run_id: Optional[str] = None,
    snapshot_after: Optional[Dict] = None,
) -> int:
    """
    Log a change to bronze_entity_changelog.
    
    Args:
        conn: Database connection
        user_id: User who owns the entity
        entity_type: 'message', 'task', 'event', 'note'
        entity_id: ID of the entity
        change_source: 'manual', 'rule', 'argus-ai'
        changes: List of changes, each with {field, from, to}
        reasoning: Optional explanation (AI always provides, humans optional)
        decision_id: Links to decisions table (for AI changes)
        run_id: Links to runs table (for AI changes)
        snapshot_after: Full entity state after change (for replay)
    
    Returns:
        The changelog_id of the created entry
    """
    from backend.queries.exec import run_sql_returning
    
    sql = """
        INSERT INTO bronze_entity_changelog (
            user_id, entity_type, entity_id, change_source,
            changes, reasoning, decision_id, run_id, snapshot_after
        ) VALUES (
            %(user_id)s, %(entity_type)s, %(entity_id)s, %(change_source)s,
            %(changes)s, %(reasoning)s, %(decision_id)s, %(run_id)s, %(snapshot_after)s
        )
        RETURNING changelog_id
    """
    
    params = {
        "user_id": user_id,
        "entity_type": entity_type,
        "entity_id": str(entity_id),
        "change_source": change_source,
        "changes": PgJson(changes),
        "reasoning": reasoning,
        "decision_id": decision_id,
        "run_id": run_id,
        "snapshot_after": PgJson(snapshot_after) if snapshot_after else None,
    }
    
    result = await run_sql_returning(conn, sql, params)
    changelog_id = result.get("changelog_id") if result else None
    
    logger.info(f"[Changelog] Logged {change_source} change to {entity_type}/{entity_id}: {len(changes)} field(s)")
    
    return changelog_id


async def log_create(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    change_source: str,
    entity_data: Dict[str, Any],
    reasoning: Optional[str] = None,
    decision_id: Optional[str] = None,
    run_id: Optional[str] = None,
) -> int:
    """
    Log entity creation.
    
    Args:
        entity_data: The full entity that was created
    """
    changes = [{
        "field": entity_type,
        "from": None,
        "to": entity_data,
    }]
    
    return await log_change(
        conn=conn,
        user_id=user_id,
        entity_type=entity_type,
        entity_id=entity_id,
        change_source=change_source,
        changes=changes,
        reasoning=reasoning or f"{entity_type.title()} created",
        decision_id=decision_id,
        run_id=run_id,
        snapshot_after=entity_data,
    )


async def log_update(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    change_source: str,
    old_values: Dict[str, Any],
    new_values: Dict[str, Any],
    reasoning: Optional[str] = None,
    decision_id: Optional[str] = None,
    run_id: Optional[str] = None,
    snapshot_after: Optional[Dict] = None,
) -> int:
    """
    Log entity update with field-level changes.
    
    Args:
        old_values: Dict of {field: old_value} for changed fields
        new_values: Dict of {field: new_value} for changed fields
    """
    changes = []
    for field in new_values.keys():
        old_val = old_values.get(field)
        new_val = new_values.get(field)
        if old_val != new_val:
            changes.append({
                "field": field,
                "from": old_val,
                "to": new_val,
            })
    
    if not changes:
        logger.debug(f"[Changelog] No actual changes detected for {entity_type}/{entity_id}")
        return None
    
    return await log_change(
        conn=conn,
        user_id=user_id,
        entity_type=entity_type,
        entity_id=entity_id,
        change_source=change_source,
        changes=changes,
        reasoning=reasoning,
        decision_id=decision_id,
        run_id=run_id,
        snapshot_after=snapshot_after,
    )


async def log_delete(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    change_source: str,
    entity_data: Dict[str, Any],
    reasoning: Optional[str] = None,
    decision_id: Optional[str] = None,
    run_id: Optional[str] = None,
) -> int:
    """
    Log entity deletion.
    
    Args:
        entity_data: The full entity state before deletion
    """
    changes = [{
        "field": entity_type,
        "from": entity_data,
        "to": None,
    }]
    
    return await log_change(
        conn=conn,
        user_id=user_id,
        entity_type=entity_type,
        entity_id=entity_id,
        change_source=change_source,
        changes=changes,
        reasoning=reasoning or f"{entity_type.title()} deleted",
        decision_id=decision_id,
        run_id=run_id,
        snapshot_after=None,
    )


async def log_classification(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    change_source: str,
    old_scope_id: Optional[str],
    new_scope_id: str,
    old_sphere_id: Optional[str] = None,
    new_sphere_id: Optional[str] = None,
    reasoning: Optional[str] = None,
    decision_id: Optional[str] = None,
    run_id: Optional[str] = None,
) -> int:
    """
    Log classification/reclassification change.
    
    Specialized for scope/sphere changes which are common in Argus.
    """
    changes = []
    
    if old_scope_id != new_scope_id:
        changes.append({
            "field": "scope_id",
            "from": old_scope_id,
            "to": new_scope_id,
        })
    
    if old_sphere_id != new_sphere_id:
        changes.append({
            "field": "sphere_id",
            "from": old_sphere_id,
            "to": new_sphere_id,
        })
    
    if not changes:
        return None
    
    return await log_change(
        conn=conn,
        user_id=user_id,
        entity_type=entity_type,
        entity_id=entity_id,
        change_source=change_source,
        changes=changes,
        reasoning=reasoning,
        decision_id=decision_id,
        run_id=run_id,
    )


async def get_changelog(
    conn,
    user_id: int,
    entity_type: str,
    entity_id: str,
    limit: int = 50,
) -> List[Dict]:
    """
    Get changelog entries for a specific entity.
    
    Returns newest first.
    """
    from backend.queries.exec import run_sql
    
    sql = """
        SELECT 
            changelog_id,
            created_at,
            change_source,
            decision_id,
            run_id,
            changes,
            reasoning,
            snapshot_after
        FROM bronze_entity_changelog
        WHERE user_id = %(user_id)s 
          AND entity_type = %(entity_type)s
          AND entity_id = %(entity_id)s
        ORDER BY created_at DESC
        LIMIT %(limit)s
    """
    
    result = await run_sql(conn, sql, {
        "user_id": user_id,
        "entity_type": entity_type,
        "entity_id": entity_id,
        "limit": limit,
    })
    
    return result or []
