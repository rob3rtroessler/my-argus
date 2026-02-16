# argus-app/backend/queries/coding_quality.py
"""
SQL query helpers for Coding Quality domain.
Includes rule IDs, case summaries, and comments.
"""
from typing import Dict, Any, List, Tuple, Optional
from datetime import datetime
import time
import json

from backend.utils.json import to_jsonable


async def get_rule_ids(
    connection: Any,  # dbsql connection (no public type available)
    health_system: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Execute query to get list of available rule IDs with metadata.
    
    Args:
        connection: Active Databricks SQL connection
        health_system: Optional health system filter
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = ["rule_id IS NOT NULL"]
    params: List[Any] = []

    if health_system:
        where_clauses.append("health_system = ?")
        params.append(health_system)

    where_sql = f"WHERE {' AND '.join(where_clauses)}"

    sql_text = f"""
        SELECT 
            rule_id,
            COUNT(DISTINCT case_id) as case_count,
            COUNT(DISTINCT service_line) as service_line_count,
            COLLECT_SET(service_line) as service_lines,
            COLLECT_SET(health_system) as health_systems,
            ANY_VALUE(label_types) as label_types,
            ANY_VALUE(case_level_evaluation) as case_level_evaluation,
            ANY_VALUE(enrichment_level) as enrichment_level
        FROM prod.ml.gold_cqa_cases_v1
        {where_sql}
        GROUP BY rule_id
        ORDER BY case_count DESC, rule_id
    """.strip()

    # Execute query and time it
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        if params:
            cur.execute(sql_text, params)
        else:
            cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()

    # Serialize rows to JSON-compatible format
    t2 = time.perf_counter()
    rows = [{cols[i]: to_jsonable(v) for i, v in enumerate(r)} for r in raw_rows]
    t3 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": len(rows),
    }

    return rows, timing


async def get_rule_id_cases(
    connection: Any,  # dbsql connection (no public type available)
    rule_id: str,
    health_system: Optional[str] = None,
    limit: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch all cases for a specific rule ID from the pre-computed gold table.
    
    Args:
        connection: Active Databricks SQL connection
        rule_id: Rule ID to filter cases (required)
        health_system: Optional health system filter
        limit: Optional row limit
        
    Returns:
        Tuple of (rows, timing_dict)
        
    Note:
        The gold table now contains pre-computed scores and acceptability.
        Category computation is done client-side using the rubric lookup.
    """
    where_clauses: List[str] = ["rule_id = ?"]
    params: List[Any] = [rule_id]

    if health_system:
        where_clauses.append("health_system = ?")
        params.append(health_system)

    where_clause = " AND ".join(where_clauses)
    limit_sql = f"LIMIT {limit}" if limit else ""

    # Simple query - all computation is now pre-done in the gold table
    sql_text = f"""
        SELECT
            case_id,
            rule_id,
            service_line,
            health_system,
            tenant,
            case_category,
            note,
            gender,
            date_of_birth,
            date_of_service,
            reason_for_visit,
            exam_description,
            icd_v1,
            cpt_v1,
            modifier_v1,
            icd_rubric_deductions,
            cpt_rubric_deductions,
            modifier_rubric_deductions,
            total_rubric_deductions,
            icd_rubric_points,
            cpt_rubric_points,
            modifier_rubric_points,
            total_rubric_points,
            icd_acceptability,
            cpt_acceptability,
            modifier_acceptability,
            total_acceptability,
            timestamp
        FROM prod.ml.gold_cqa_cases_v1
        WHERE {where_clause}
        {limit_sql}
    """.strip()

    # Execute query and time it
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, params)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()

    # Serialize rows to JSON-compatible format
    t2 = time.perf_counter()
    rows = [{cols[i]: to_jsonable(v) for i, v in enumerate(r)} for r in raw_rows]
    t3 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": len(rows),
    }

    return rows, timing


# =============================================================================
# Comments Query Helpers
# =============================================================================

async def get_comments(
    connection: Any,  # dbsql connection (no public type available)
    case_id: Optional[str] = None,
    rule_id: Optional[str] = None,
    comment_location: Optional[str] = None,
    code_value: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch comments for a specific case OR all cases in a rule, optionally filtered by location and code.
    
    Args:
        connection: Active Databricks SQL connection
        case_id: Unique identifier for the coding quality case (required if rule_id not set)
        rule_id: Rule ID to filter comments (optional)
        comment_location: Optional filter for location (GENERAL, ICD, CPT, MODIFIER)
        code_value: Optional filter for specific code (e.g., R41.82)
        
    Returns:
        Tuple of (rows, timing_dict)
        
    Examples:
        - get_comments(conn, case_id="case123") - All comments for case123
        - get_comments(conn, rule_id="RULE-1") - All comments for RULE-1 (via join)
    """
    where_clauses: List[str] = [
        "is_deleted = FALSE"  # Exclude soft-deleted comments
    ]
    params: List[Any] = []

    if case_id:
        where_clauses.append("case_id = ?")
        params.append(case_id)
    
    if comment_location:
        where_clauses.append("comment_location = ?")
        params.append(comment_location)
    
    if code_value:
        where_clauses.append("code_value = ?")
        params.append(code_value)

    where_sql = f"WHERE {' AND '.join(where_clauses)}"

    # If filtering by rule_id, we need to join with the cases table to find matching case_ids
    # Note: This assumes dev.argus.silver_coding_quality_case_comments has case_id but NOT rule_id
    # We check BOTH the gold table AND the sampled table to support Quality Report module
    if rule_id:
        sql_text = f"""
            SELECT DISTINCT
                c.comment_id,
                c.case_id,
                c.user_email,
                c.comment_location,
                c.code_value,
                c.comment_text,
                c.created_at,
                c.updated_at,
                c.is_deleted,
                c.deleted_at
            FROM dev.argus.silver_coding_quality_case_comments c
            INNER JOIN (
                -- Union of case_ids from both gold table and sampled table
                SELECT case_id FROM prod.ml.gold_cqa_cases_v1 WHERE rule_id = ?
                UNION
                SELECT case_id FROM dev.argus.silver_coding_quality_sampled_cases WHERE rule_id = ?
            ) cases ON c.case_id = cases.case_id
            WHERE c.is_deleted = FALSE
            ORDER BY c.created_at ASC
        """.strip()
        params = [rule_id, rule_id] # Pass rule_id twice for both tables in UNION
    else:
        # Standard query by case_id
        sql_text = f"""
            SELECT 
                comment_id,
                case_id,
                user_email,
                comment_location,
                code_value,
                comment_text,
                created_at,
                updated_at,
                is_deleted,
                deleted_at
            FROM dev.argus.silver_coding_quality_case_comments
            {where_sql}
            ORDER BY created_at ASC
        """.strip()

    # Execute query and time it
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, params)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()

    # Serialize rows to JSON-compatible format
    t2 = time.perf_counter()
    rows = [{cols[i]: to_jsonable(v) for i, v in enumerate(r)} for r in raw_rows]
    t3 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": len(rows),
    }

    return rows, timing


async def insert_comment(
    connection: Any,  # dbsql connection (no public type available)
    case_id: str,
    user_email: str,
    comment_location: str,
    comment_text: str,
    code_value: Optional[str] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Insert a new comment into the database.
    
    Args:
        connection: Active Databricks SQL connection
        case_id: Unique identifier for the coding quality case
        user_email: Email of the user creating the comment
        comment_location: Location of the comment (GENERAL, ICD, CPT, MODIFIER)
        comment_text: The actual comment text
        code_value: Optional specific code value (required for ICD/CPT/MODIFIER)
        
    Returns:
        Tuple of (created_comment_dict, timing_dict)
        
    Note:
        - comment_id is auto-generated by the database
        - created_at is auto-set to CURRENT_TIMESTAMP()
        - is_deleted defaults to FALSE
    """
    # Prepare INSERT statement
    sql_text = """
        INSERT INTO dev.argus.silver_coding_quality_case_comments 
        (case_id, user_email, comment_location, code_value, comment_text)
        VALUES (?, ?, ?, ?, ?)
    """.strip()
    
    params = [case_id, user_email, comment_location, code_value, comment_text]

    # Execute INSERT and time it
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, params)
    t1 = time.perf_counter()

    # Fetch the inserted comment (using case_id, user_email, and created_at to find it)
    # Note: This is a workaround since Databricks doesn't support RETURNING clause
    fetch_sql = """
        SELECT 
            comment_id,
            case_id,
            user_email,
            comment_location,
            code_value,
            comment_text,
            created_at,
            updated_at,
            is_deleted,
            deleted_at
        FROM dev.argus.silver_coding_quality_case_comments
        WHERE case_id = ? 
          AND user_email = ? 
          AND comment_text = ?
        ORDER BY created_at DESC
        LIMIT 1
    """.strip()

    t2 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(fetch_sql, [case_id, user_email, comment_text])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    t3 = time.perf_counter()

    if not raw_row:
        raise Exception("Failed to retrieve inserted comment")

    # Serialize to JSON-compatible format
    t4 = time.perf_counter()
    created_comment = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)}
    t5 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0 + t3 - t2) * 1000, 1),  # Insert + fetch
        "serialize_ms": round((t5 - t4) * 1000, 1),
        "total_ms": round((t5 - t0) * 1000, 1),
        "row_count": 1,
    }

    return created_comment, timing


async def get_comment_by_id(connection, comment_id: int):
    """
    Fetch a single comment by its ID (including soft-deleted ones).
    
    This is used for ownership checks before update/delete operations.
    
    Args:
        connection: Databricks SQL connection
        comment_id: Unique identifier of the comment
        
    Returns:
        dict: Comment data or None if not found
        dict: Timing information
    """
    t0 = time.perf_counter()
    
    sql = """
        SELECT 
            comment_id,
            case_id,
            user_email,
            comment_location,
            code_value,
            comment_text,
            created_at,
            updated_at,
            is_deleted,
            deleted_at
        FROM dev.argus.silver_coding_quality_case_comments
        WHERE comment_id = ?
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql, [comment_id])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    
    t1 = time.perf_counter()
    
    if not raw_row:
        timing = {
            "query_ms": round((t1 - t0) * 1000, 1),
            "serialize_ms": 0.0,
            "total_ms": round((t1 - t0) * 1000, 1),
            "row_count": 0,
        }
        return None, timing
    
    # Serialize to JSON-compatible format
    t2 = time.perf_counter()
    comment = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)}
    t3 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return comment, timing


async def update_comment(connection, comment_id: int, comment_text: str):
    """
    Update the text of an existing comment.
    
    Sets the comment_text and updated_at timestamp.
    Only non-deleted comments can be updated.
    
    Args:
        connection: Databricks SQL connection
        comment_id: Unique identifier of the comment to update
        comment_text: New comment text
        
    Returns:
        dict: Updated comment data
        dict: Timing information
        
    Raises:
        Exception: If comment not found or update fails
    """
    t0 = time.perf_counter()
    
    # Update the comment
    update_sql = """
        UPDATE dev.argus.silver_coding_quality_case_comments
        SET 
            comment_text = ?,
            updated_at = CURRENT_TIMESTAMP()
        WHERE comment_id = ?
          AND is_deleted = 0
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(update_sql, [comment_text, comment_id])
    
    t1 = time.perf_counter()
    
    # Fetch the updated comment
    fetch_sql = """
        SELECT 
            comment_id,
            case_id,
            user_email,
            comment_location,
            code_value,
            comment_text,
            created_at,
            updated_at,
            is_deleted,
            deleted_at
        FROM dev.argus.silver_coding_quality_case_comments
        WHERE comment_id = ?
    """.strip()
    
    t2 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(fetch_sql, [comment_id])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    t3 = time.perf_counter()
    
    if not raw_row:
        raise Exception(f"Failed to retrieve updated comment {comment_id}")
    
    # Serialize to JSON-compatible format
    t4 = time.perf_counter()
    updated_comment = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)}
    t5 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0 + t3 - t2) * 1000, 1),  # Update + fetch
        "serialize_ms": round((t5 - t4) * 1000, 1),
        "total_ms": round((t5 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return updated_comment, timing


async def soft_delete_comment(connection, comment_id: int):
    """
    Soft delete a comment by setting is_deleted flag.
    
    Sets is_deleted = 1 and deleted_at timestamp.
    Only non-deleted comments can be deleted.
    
    Args:
        connection: Databricks SQL connection
        comment_id: Unique identifier of the comment to delete
        
    Returns:
        bool: True if deletion was successful
        dict: Timing information
        
    Raises:
        Exception: If comment not found or already deleted
    """
    t0 = time.perf_counter()
    
    sql = """
        UPDATE dev.argus.silver_coding_quality_case_comments
        SET 
            is_deleted = 1,
            deleted_at = CURRENT_TIMESTAMP()
        WHERE comment_id = ?
          AND is_deleted = 0
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql, [comment_id])
        # Note: Databricks SQL doesn't support rowcount reliably
        # We'll verify success by checking if the comment exists and is now deleted
    
    t1 = time.perf_counter()
    
    # Verify the deletion
    verify_sql = """
        SELECT is_deleted
        FROM dev.argus.silver_coding_quality_case_comments
        WHERE comment_id = ?
    """.strip()
    
    t2 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(verify_sql, [comment_id])
        result = cur.fetchone()
    t3 = time.perf_counter()
    
    if not result:
        raise Exception(f"Comment {comment_id} not found")
    
    if result[0] != 1:
        raise Exception(f"Failed to delete comment {comment_id}")
    
    timing = {
        "query_ms": round((t1 - t0 + t3 - t2) * 1000, 1),  # Update + verify
        "serialize_ms": 0.0,
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return True, timing


async def get_slicer_data(
    connection: Any,  # dbsql connection
    rule_id: str,
    health_system: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Execute query to get all cases from gold_cqa_cases_v1 for slicer visualization.
    
    Args:
        connection: Active Databricks SQL connection
        rule_id: Rule ID to filter by (required)
        health_system: Optional health system filter
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = ["rule_id = ?"]
    params: List[Any] = [rule_id]

    if health_system:
        where_clauses.append("health_system = ?")
        params.append(health_system)

    where_sql = f"WHERE {' AND '.join(where_clauses)}"

    sql_text = f"""
        SELECT *
        FROM prod.ml.gold_cqa_cases_v1
        {where_sql}
    """.strip()

    # Execute query and time it
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, params)
        columns = [desc[0] for desc in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()

    # Serialize to JSON-able format
    t2 = time.perf_counter()
    rows = [to_jsonable(dict(zip(columns, row))) for row in raw_rows]
    t3 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": len(rows),
    }

    return rows, timing


# =============================================================================
# Kaleidoscope Configuration Query Helpers
# =============================================================================

async def get_configs(
    connection: Any,
    user_email: str,
    rule_id: Optional[str] = None,
    include_global: bool = True,
    include_public: bool = True,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch configurations visible to the user.
    
    A config is visible if:
      - User owns it (user_email matches), OR
      - It's public AND (global OR matches the rule_id)
    
    Args:
        connection: Active Databricks SQL connection
        user_email: Email of the requesting user
        rule_id: Optional rule ID to filter by
        include_global: If True, include global configs
        include_public: If True, include public configs from other users
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    t0 = time.perf_counter()
    
    # Build WHERE clause
    # User can see configs they own, OR configs that are public
    where_parts = ["is_deleted = FALSE"]
    params: List[Any] = []
    
    visibility_conditions = ["user_email = ?"]
    params.append(user_email)
    
    if include_public:
        visibility_conditions.append("is_public = TRUE")
    
    where_parts.append(f"({' OR '.join(visibility_conditions)})")
    
    # Scope filtering
    if rule_id:
        if include_global:
            where_parts.append("(is_global = TRUE OR rule_id = ?)")
            params.append(rule_id)
        else:
            where_parts.append("rule_id = ?")
            params.append(rule_id)
    elif not include_global:
        where_parts.append("is_global = FALSE")
    
    where_sql = f"WHERE {' AND '.join(where_parts)}"
    
    sql = f"""
        SELECT 
            config_id,
            config_name,
            config_description,
            user_email,
            rule_id,
            is_global,
            is_public,
            config_json,
            created_at,
            updated_at,
            is_deleted,
            deleted_at
        FROM dev.argus.silver_coding_quality_configs
        {where_sql}
        ORDER BY created_at DESC
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    
    t1 = time.perf_counter()
    
    # Serialize rows
    t2 = time.perf_counter()
    rows = [{cols[i]: to_jsonable(v) for i, v in enumerate(r)} for r in raw_rows]
    t3 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return rows, timing


async def insert_config(
    connection: Any,
    config_name: str,
    user_email: str,
    config_json: str,
    config_description: Optional[str] = None,
    rule_id: Optional[str] = None,
    is_global: bool = False,
    is_public: bool = False,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Insert a new configuration.
    
    Args:
        connection: Active Databricks SQL connection
        config_name: Display name
        user_email: Email of the creator
        config_json: Full configuration as JSON string
        config_description: Optional description
        rule_id: Optional rule ID (NULL for global)
        is_global: Whether this applies to all rules
        is_public: Whether this is visible to all users
        
    Returns:
        Tuple of (created_config_dict, timing_dict)
    """
    t0 = time.perf_counter()
    
    insert_sql = """
        INSERT INTO dev.argus.silver_coding_quality_configs 
            (config_name, config_description, user_email, rule_id, is_global, is_public, config_json)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(insert_sql, [
            config_name,
            config_description,
            user_email,
            rule_id,
            is_global,
            is_public,
            config_json,
        ])
    
    t1 = time.perf_counter()
    
    # Fetch the created config (get the auto-generated ID)
    select_sql = """
        SELECT 
            config_id, config_name, config_description, user_email,
            rule_id, is_global, is_public, config_json, created_at
        FROM dev.argus.silver_coding_quality_configs
        WHERE user_email = ? AND config_name = ?
        ORDER BY created_at DESC
        LIMIT 1
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(select_sql, [user_email, config_name])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    
    t2 = time.perf_counter()
    
    if not raw_row:
        raise Exception("Failed to retrieve created configuration")
    
    config = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)}
    t3 = time.perf_counter()
    
    timing = {
        "query_ms": round((t2 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return config, timing


async def get_config_by_id(
    connection: Any,
    config_id: int,
) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch a single configuration by ID (including deleted ones for ownership checks).
    
    Args:
        connection: Databricks SQL connection
        config_id: Unique identifier
        
    Returns:
        Tuple of (config_dict or None, timing_dict)
    """
    t0 = time.perf_counter()
    
    sql = """
        SELECT 
            config_id, config_name, config_description, user_email,
            rule_id, is_global, is_public, config_json,
            created_at, updated_at, is_deleted, deleted_at
        FROM dev.argus.silver_coding_quality_configs
        WHERE config_id = ?
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql, [config_id])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    
    t1 = time.perf_counter()
    
    if not raw_row:
        timing = {
            "query_ms": round((t1 - t0) * 1000, 1),
            "serialize_ms": 0.0,
            "total_ms": round((t1 - t0) * 1000, 1),
            "row_count": 0,
        }
        return None, timing
    
    t2 = time.perf_counter()
    config = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)}
    t3 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t3 - t2) * 1000, 1),
        "total_ms": round((t3 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return config, timing


async def update_config_query(
    connection: Any,
    config_id: int,
    config_name: Optional[str] = None,
    config_description: Optional[str] = None,
    is_global: Optional[bool] = None,
    is_public: Optional[bool] = None,
    config_json: Optional[str] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Update an existing configuration.
    Only provided (non-None) fields will be updated.
    
    Args:
        connection: Databricks SQL connection
        config_id: ID of config to update
        config_name: New name (optional)
        config_description: New description (optional)
        is_global: New global flag (optional)
        is_public: New public flag (optional)
        config_json: New JSON (optional)
        
    Returns:
        Tuple of (updated_config_dict, timing_dict)
    """
    t0 = time.perf_counter()
    
    # Build SET clause dynamically
    set_parts = ["updated_at = CURRENT_TIMESTAMP()"]
    params: List[Any] = []
    
    if config_name is not None:
        set_parts.append("config_name = ?")
        params.append(config_name)
    if config_description is not None:
        set_parts.append("config_description = ?")
        params.append(config_description)
    if is_global is not None:
        set_parts.append("is_global = ?")
        params.append(is_global)
    if is_public is not None:
        set_parts.append("is_public = ?")
        params.append(is_public)
    if config_json is not None:
        set_parts.append("config_json = ?")
        params.append(config_json)
    
    params.append(config_id)
    
    update_sql = f"""
        UPDATE dev.argus.silver_coding_quality_configs
        SET {', '.join(set_parts)}
        WHERE config_id = ? AND is_deleted = FALSE
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(update_sql, params)
    
    t1 = time.perf_counter()
    
    # Fetch updated config
    updated_config, _ = await get_config_by_id(connection, config_id)
    t2 = time.perf_counter()
    
    if not updated_config:
        raise Exception(f"Failed to retrieve updated configuration {config_id}")
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return updated_config, timing


async def delete_config_query(
    connection: Any,
    config_id: int,
) -> Tuple[bool, Dict[str, Any]]:
    """
    Soft delete a configuration.
    Sets is_deleted=TRUE and deleted_at timestamp.
    
    Args:
        connection: Databricks SQL connection
        config_id: ID of config to delete
        
    Returns:
        Tuple of (success_bool, timing_dict)
    """
    t0 = time.perf_counter()
    
    delete_sql = """
        UPDATE dev.argus.silver_coding_quality_configs
        SET 
            is_deleted = TRUE,
            deleted_at = CURRENT_TIMESTAMP()
        WHERE config_id = ? AND is_deleted = FALSE
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(delete_sql, [config_id])
    
    t1 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": 0.0,
        "total_ms": round((t1 - t0) * 1000, 1),
        "row_count": 1,
    }
    
    return True, timing


# =============================================================================
# Exclusion Rules Query Helpers
# =============================================================================

async def get_exclusion_rules(
    connection: Any,
    rule_id: str,
    include_disabled: bool = False,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch exclusion rules for a specific sample (rule_id).
    
    Args:
        connection: Databricks SQL connection
        rule_id: The sample/dataset rule_id (e.g., "MLEN-2712-1")
        include_disabled: Whether to include disabled rules
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    t0 = time.perf_counter()
    
    where_clauses = ["rule_id = ?", "is_deleted = FALSE"]
    params = [rule_id]
    
    if not include_disabled:
        where_clauses.append("is_enabled = TRUE")
    
    where_sql = " AND ".join(where_clauses)
    
    sql = f"""
        SELECT 
            rule_id_pk,
            rule_id,
            rule_name,
            conditions_json,
            logic,
            is_enabled,
            created_by,
            created_at,
            updated_at
        FROM dev.argus.silver_coding_quality_exclusion_rules
        WHERE {where_sql}
        ORDER BY created_at DESC
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    
    t1 = time.perf_counter()
    
    # Convert to dicts
    rows = []
    for raw in raw_rows:
        row = dict(zip(cols, raw))
        # Parse JSON conditions
        if row.get('conditions_json'):
            try:
                row['conditions'] = json.loads(row['conditions_json'])
            except:
                row['conditions'] = []
        else:
            row['conditions'] = []
        rows.append(row)
    
    t2 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return rows, timing


async def create_exclusion_rule(
    connection: Any,
    rule_id: str,
    rule_name: str,
    conditions: List[Dict[str, Any]],
    logic: str,
    user_email: str,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Create a new exclusion rule.
    
    Args:
        connection: Databricks SQL connection
        rule_id: The sample/dataset rule_id
        rule_name: User-friendly name for the rule
        conditions: List of condition objects
        logic: 'AND' or 'OR'
        user_email: Email of the user creating the rule
        
    Returns:
        Tuple of (created_rule, timing_dict)
    """
    t0 = time.perf_counter()
    
    conditions_json = json.dumps(conditions)
    
    insert_sql = """
        INSERT INTO dev.argus.silver_coding_quality_exclusion_rules 
        (rule_id, rule_name, conditions_json, logic, created_by)
        VALUES (?, ?, ?, ?, ?)
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(insert_sql, [rule_id, rule_name, conditions_json, logic, user_email])
    
    t1 = time.perf_counter()
    
    # Fetch the created rule
    fetch_sql = """
        SELECT 
            rule_id_pk,
            rule_id,
            rule_name,
            conditions_json,
            logic,
            is_enabled,
            created_by,
            created_at,
            updated_at
        FROM dev.argus.silver_coding_quality_exclusion_rules
        WHERE rule_id = ? 
          AND rule_name = ? 
          AND created_by = ?
          AND is_deleted = FALSE
        ORDER BY created_at DESC
        LIMIT 1
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(fetch_sql, [rule_id, rule_name, user_email])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    
    t2 = time.perf_counter()
    
    if not raw_row:
        raise Exception("Failed to fetch created exclusion rule")
    
    row = dict(zip(cols, raw_row))
    if row.get('conditions_json'):
        try:
            row['conditions'] = json.loads(row['conditions_json'])
        except:
            row['conditions'] = []
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "fetch_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
    }
    
    return row, timing


async def update_exclusion_rule(
    connection: Any,
    rule_id_pk: int,
    updates: Dict[str, Any],
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Update an existing exclusion rule.
    
    Args:
        connection: Databricks SQL connection
        rule_id_pk: Primary key of the rule to update
        updates: Dict of fields to update (rule_name, conditions, logic, is_enabled)
        
    Returns:
        Tuple of (updated_rule, timing_dict)
    """
    t0 = time.perf_counter()
    
    set_parts = ["updated_at = CURRENT_TIMESTAMP()"]
    params = []
    
    if 'rule_name' in updates:
        set_parts.append("rule_name = ?")
        params.append(updates['rule_name'])
    
    if 'conditions' in updates:
        set_parts.append("conditions_json = ?")
        params.append(json.dumps(updates['conditions']))
    
    if 'logic' in updates:
        set_parts.append("logic = ?")
        params.append(updates['logic'])
    
    if 'is_enabled' in updates:
        set_parts.append("is_enabled = ?")
        params.append(updates['is_enabled'])
    
    params.append(rule_id_pk)
    
    update_sql = f"""
        UPDATE dev.argus.silver_coding_quality_exclusion_rules
        SET {', '.join(set_parts)}
        WHERE rule_id_pk = ? AND is_deleted = FALSE
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(update_sql, params)
    
    t1 = time.perf_counter()
    
    # Fetch updated rule
    fetch_sql = """
        SELECT 
            rule_id_pk,
            rule_id,
            rule_name,
            conditions_json,
            logic,
            is_enabled,
            created_by,
            created_at,
            updated_at
        FROM dev.argus.silver_coding_quality_exclusion_rules
        WHERE rule_id_pk = ?
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(fetch_sql, [rule_id_pk])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    
    t2 = time.perf_counter()
    
    if not raw_row:
        raise Exception(f"Exclusion rule {rule_id_pk} not found")
    
    row = dict(zip(cols, raw_row))
    if row.get('conditions_json'):
        try:
            row['conditions'] = json.loads(row['conditions_json'])
        except:
            row['conditions'] = []
    
    timing = {
        "update_ms": round((t1 - t0) * 1000, 1),
        "fetch_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
    }
    
    return row, timing


async def delete_exclusion_rule(
    connection: Any,
    rule_id_pk: int,
) -> Tuple[bool, Dict[str, Any]]:
    """
    Soft delete an exclusion rule.
    
    Args:
        connection: Databricks SQL connection
        rule_id_pk: Primary key of the rule to delete
        
    Returns:
        Tuple of (success_bool, timing_dict)
    """
    t0 = time.perf_counter()
    
    delete_sql = """
        UPDATE dev.argus.silver_coding_quality_exclusion_rules
        SET 
            is_deleted = TRUE,
            deleted_at = CURRENT_TIMESTAMP()
        WHERE rule_id_pk = ? AND is_deleted = FALSE
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(delete_sql, [rule_id_pk])
    
    t1 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "total_ms": round((t1 - t0) * 1000, 1),
    }
    
    return True, timing

