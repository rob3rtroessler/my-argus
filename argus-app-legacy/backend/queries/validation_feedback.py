# argus-app/backend/queries/validation_feedback.py
"""
Query helpers for Customer Validation Feedback operations.
Handles CRUD operations for feedback with history tracking.
"""
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple
from datetime import datetime


# Table name for feedback
FEEDBACK_TABLE = "dev.argus.validation_case_feedback"


async def get_feedback_for_code(
    connection: Any,
    case_id: str,
    code_value: str,
    code_type: str,
) -> Tuple[Optional[Dict], List[Dict], Dict]:
    """
    Get current feedback and history for a specific code.
    
    Args:
        connection: Databricks SQL connection
        case_id: Case identifier
        code_value: The specific code (e.g., 99213, R41.82)
        code_type: CPT, ICD, or MODIFIER
        
    Returns:
        Tuple of (current_feedback, history_list, timing_info)
    """
    t0 = time.perf_counter()
    
    sql = f"""
        SELECT 
            feedback_id,
            case_id,
            code_value,
            code_type,
            feedback_type,
            comment,
            user_email,
            tenant,
            is_current,
            created_at,
            superseded_at
        FROM {FEEDBACK_TABLE}
        WHERE case_id = ? 
          AND code_value = ? 
          AND code_type = ?
        ORDER BY created_at DESC
    """
    
    cursor = connection.cursor()
    cursor.execute(sql, [case_id, code_value, code_type])
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()
    
    t1 = time.perf_counter()
    
    current = None
    history = []
    
    for row in rows:
        entry = dict(zip(columns, row))
        if entry.get('is_current'):
            current = entry
        else:
            history.append(entry)
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return current, history, timing


async def get_feedback_for_case(
    connection: Any,
    case_id: str,
) -> Tuple[List[Dict], Dict]:
    """
    Get all feedback entries for a case (all codes).
    
    Args:
        connection: Databricks SQL connection
        case_id: Case identifier
        
    Returns:
        Tuple of (feedback_list, timing_info)
    """
    t0 = time.perf_counter()
    
    sql = f"""
        SELECT 
            feedback_id,
            case_id,
            code_value,
            code_type,
            feedback_type,
            comment,
            user_email,
            tenant,
            is_current,
            created_at,
            superseded_at
        FROM {FEEDBACK_TABLE}
        WHERE case_id = ?
        ORDER BY code_type, code_value, created_at DESC
    """
    
    cursor = connection.cursor()
    cursor.execute(sql, [case_id])
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()
    
    t1 = time.perf_counter()
    
    feedback_list = [dict(zip(columns, row)) for row in rows]
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return feedback_list, timing


async def get_feedback_summary_for_cases(
    connection: Any,
    case_ids: List[str],
) -> Tuple[List[Dict], Dict]:
    """
    Get feedback summary for multiple cases (for case list display).
    
    Aggregates across all codes on each case to determine:
    - has_agree: Any code has agree feedback
    - has_disagree: Any code has disagree feedback
    - has_notes: Any case-level note OR any code has a comment
    
    Since we're working with a small feedback table, we fetch ALL summaries
    and let the frontend filter. This avoids Databricks' 256 parameter limit.
    
    Args:
        connection: Databricks SQL connection
        case_ids: List of case identifiers (used for filtering)
        
    Returns:
        Tuple of (summaries_list, timing_info)
    """
    t0 = time.perf_counter()
    
    # Fetch all feedback summaries with proper aggregation
    # - Count agrees (is_current AND feedback_type = 'agree')
    # - Count disagrees (is_current AND feedback_type = 'disagree')
    # - Count notes (is_current AND feedback_type = 'note') OR any comment exists
    sql = f"""
        SELECT 
            case_id,
            COUNT(*) as feedback_count,
            SUM(CASE WHEN is_current = true AND feedback_type = 'agree' THEN 1 ELSE 0 END) as agree_count,
            SUM(CASE WHEN is_current = true AND feedback_type = 'disagree' THEN 1 ELSE 0 END) as disagree_count,
            SUM(CASE WHEN is_current = true AND feedback_type = 'note' THEN 1 ELSE 0 END) as note_count,
            SUM(CASE WHEN comment IS NOT NULL AND comment != '' THEN 1 ELSE 0 END) as comment_count
        FROM {FEEDBACK_TABLE}
        GROUP BY case_id
    """
    
    cursor = connection.cursor()
    cursor.execute(sql)
    columns = [desc[0] for desc in cursor.description]
    rows = cursor.fetchall()
    cursor.close()
    
    t1 = time.perf_counter()
    
    # Convert case_ids to set for O(1) lookup (if filtering is desired later)
    case_id_set = set(case_ids) if case_ids else None
    
    summaries = []
    for row in rows:
        entry = dict(zip(columns, row))
        # If case_ids provided and this case_id isn't in the list, skip
        if case_id_set and entry["case_id"] not in case_id_set:
            continue
        
        has_agree = (entry.get("agree_count") or 0) > 0
        has_disagree = (entry.get("disagree_count") or 0) > 0
        has_notes = (entry.get("note_count") or 0) > 0 or (entry.get("comment_count") or 0) > 0
        
        # Derive overall status: disagree takes priority over agree
        if has_disagree:
            overall_status = "disagree"
        elif has_agree:
            overall_status = "agree"
        elif has_notes:
            overall_status = "note"
        else:
            overall_status = None
        
        summaries.append({
            "case_id": entry["case_id"],
            "feedback_count": entry["feedback_count"],
            "has_agree": has_agree,
            "has_disagree": has_disagree,
            "has_notes": has_notes,
            "overall_status": overall_status,
            # Keep for backwards compatibility
            "current_feedback_type": overall_status,
            "has_current_feedback": overall_status is not None,
        })
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "row_count": len(rows),
        "filtered_count": len(summaries),
    }
    
    return summaries, timing


async def insert_feedback(
    connection: Any,
    case_id: str,
    code_value: str,
    code_type: str,
    feedback_type: str,
    user_email: str,
    comment: Optional[str] = None,
    tenant: Optional[str] = None,
) -> Tuple[Dict, Dict]:
    """
    Insert new feedback, moving any existing current feedback to history.
    
    Args:
        connection: Databricks SQL connection
        case_id: Case identifier
        code_value: The specific code
        code_type: CPT, ICD, or MODIFIER
        feedback_type: agree or disagree
        user_email: Email of submitting user
        comment: Optional comment text
        tenant: Optional tenant/customer
        
    Returns:
        Tuple of (created_feedback, timing_info)
    """
    t0 = time.perf_counter()
    cursor = connection.cursor()
    
    # Step 1: Mark existing current feedback as superseded
    supersede_sql = f"""
        UPDATE {FEEDBACK_TABLE}
        SET is_current = false,
            superseded_at = CURRENT_TIMESTAMP()
        WHERE case_id = ?
          AND code_value = ?
          AND code_type = ?
          AND is_current = true
    """
    cursor.execute(supersede_sql, [case_id, code_value, code_type])
    
    t1 = time.perf_counter()
    
    # Step 2: Insert new feedback
    feedback_id = str(uuid.uuid4())
    created_at = datetime.utcnow()
    
    insert_sql = f"""
        INSERT INTO {FEEDBACK_TABLE} (
            feedback_id,
            case_id,
            code_value,
            code_type,
            feedback_type,
            comment,
            user_email,
            tenant,
            is_current,
            created_at,
            superseded_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, true, ?, NULL)
    """
    
    cursor.execute(insert_sql, [
        feedback_id,
        case_id,
        code_value,
        code_type,
        feedback_type,
        comment,
        user_email,
        tenant,
        created_at,
    ])
    cursor.close()
    
    t2 = time.perf_counter()
    
    created_feedback = {
        "feedback_id": feedback_id,
        "case_id": case_id,
        "code_value": code_value,
        "code_type": code_type,
        "feedback_type": feedback_type,
        "comment": comment,
        "user_email": user_email,
        "tenant": tenant,
        "is_current": True,
        "created_at": created_at,
        "superseded_at": None,
    }
    
    timing = {
        "supersede_ms": round((t1 - t0) * 1000, 1),
        "insert_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
    }
    
    return created_feedback, timing


async def get_feedback_by_id(
    connection: Any,
    feedback_id: str,
) -> Tuple[Optional[Dict], Dict]:
    """
    Get a specific feedback entry by ID.
    
    Args:
        connection: Databricks SQL connection
        feedback_id: UUID of the feedback entry
        
    Returns:
        Tuple of (feedback_dict or None, timing_info)
    """
    t0 = time.perf_counter()
    
    sql = f"""
        SELECT 
            feedback_id,
            case_id,
            code_value,
            code_type,
            feedback_type,
            comment,
            user_email,
            tenant,
            is_current,
            created_at,
            superseded_at
        FROM {FEEDBACK_TABLE}
        WHERE feedback_id = ?
    """
    
    cursor = connection.cursor()
    cursor.execute(sql, [feedback_id])
    columns = [desc[0] for desc in cursor.description]
    row = cursor.fetchone()
    cursor.close()
    
    t1 = time.perf_counter()
    
    feedback = dict(zip(columns, row)) if row else None
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "row_count": 1 if feedback else 0,
    }
    
    return feedback, timing


async def update_feedback(
    connection: Any,
    feedback_id: str,
    comment: Optional[str],
) -> Tuple[Dict, Dict]:
    """
    Update the comment on an existing feedback entry.
    
    Args:
        connection: Databricks SQL connection
        feedback_id: UUID of the feedback entry
        comment: New comment text (can be None to clear)
        
    Returns:
        Tuple of (updated_feedback, timing_info)
    """
    t0 = time.perf_counter()
    
    sql = f"""
        UPDATE {FEEDBACK_TABLE}
        SET comment = ?
        WHERE feedback_id = ?
    """
    
    cursor = connection.cursor()
    cursor.execute(sql, [comment, feedback_id])
    cursor.close()
    
    t1 = time.perf_counter()
    
    # Fetch updated record
    updated_feedback, fetch_timing = await get_feedback_by_id(connection, feedback_id)
    
    timing = {
        "update_ms": round((t1 - t0) * 1000, 1),
        "fetch_ms": fetch_timing["query_ms"],
        "total_ms": round((time.perf_counter() - t0) * 1000, 1),
    }
    
    return updated_feedback, timing


async def delete_feedback(
    connection: Any,
    feedback_id: str,
) -> Tuple[bool, Dict]:
    """
    Delete a feedback entry (hard delete).
    
    Note: Only historical entries should be deleted. Deleting current
    feedback should be done through the insert flow (which supersedes).
    
    Args:
        connection: Databricks SQL connection
        feedback_id: UUID of the feedback entry
        
    Returns:
        Tuple of (success_bool, timing_info)
    """
    t0 = time.perf_counter()
    
    sql = f"""
        DELETE FROM {FEEDBACK_TABLE}
        WHERE feedback_id = ?
    """
    
    cursor = connection.cursor()
    cursor.execute(sql, [feedback_id])
    cursor.close()
    
    t1 = time.perf_counter()
    
    timing = {
        "delete_ms": round((t1 - t0) * 1000, 1),
    }
    
    return True, timing

