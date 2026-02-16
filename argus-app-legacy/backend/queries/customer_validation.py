"""
Customer Validation Query Functions

Fetches case data from the constitution cases table for customer validation.
Queries a curated set of benchmark cases representing the coding quality rubric.

Table: dev.argus.silver_coding_quality_constitution_cases
"""

import time
from typing import Any, Dict, List, Optional, Tuple

from backend.utils.json import to_jsonable


# Table for customer validation (constitution/benchmark cases)
VALIDATION_TABLE = "dev.argus.silver_coding_quality_constitution_cases"


async def get_validation_sources(
    connection: Any,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch available data sources (distinct rule_ids) from the constitution table.
    
    Returns list of sources with case counts for selection in the UI.
    
    Args:
        connection: Active Databricks SQL connection
        
    Returns:
        Tuple of (sources_list, timing_dict)
    """
    sql_text = f"""
        SELECT
            rule_id,
            COUNT(*) as case_count,
            COUNT(DISTINCT service_line) as service_line_count,
            ROUND(AVG(total_rubric_points), 2) as avg_score
        FROM {VALIDATION_TABLE}
        GROUP BY rule_id
        ORDER BY rule_id
    """.strip()

    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()

    sources = [{cols[i]: to_jsonable(v) for i, v in enumerate(r)} for r in raw_rows]
    t2 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": len(sources),
    }

    return sources, timing


async def get_validation_cases(
    connection: Any,
    rule_id: Optional[str] = None,
    health_system: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch cases from the constitution table for customer validation.
    
    Can filter by rule_id to load specific datasets, or load all if not specified.
    Cases span multiple service lines (Radiology, Surgery, Pathology, BSP).
    
    Args:
        connection: Active Databricks SQL connection
        rule_id: Optional rule_id to filter by specific dataset
        health_system: Optional health system filter (rarely used)
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = []
    params: List[Any] = []

    if rule_id:
        where_clauses.append("rule_id = ?")
        params.append(rule_id)

    if health_system:
        where_clauses.append("health_system = ?")
        params.append(health_system)

    where_clause = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    # Schema from dev.argus.silver_coding_quality_constitution_cases
    sql_text = f"""
        SELECT
            case_id,
            rule_id,
            uci,
            external_id,
            service_line,
            health_system,
            tenant,
            case_category,
            grading_backend,
            rubric_version,
            evaluation_type,
            enrichment_level,
            label_types,
            case_level_evaluation,
            note,
            gender,
            date_of_birth,
            date_of_service,
            reason_for_visit,
            exam_description,
            specimen_sources,
            input_label_sets,
            icd_v0,
            cpt_v0,
            modifier_v0,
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
            icd_highest_legacy_error,
            cpt_highest_legacy_error,
            modifier_highest_legacy_error,
            icd_acceptability,
            cpt_acceptability,
            modifier_acceptability,
            total_acceptability,
            icd_legacy_acceptability,
            cpt_legacy_acceptability,
            modifier_legacy_acceptability,
            timestamp,
            created_year,
            created_month,
            span_annotation_enabled,
            is_constitutional_case
        FROM {VALIDATION_TABLE}
        {where_clause}
        ORDER BY service_line, case_category, total_rubric_points DESC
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


async def get_validation_summary(
    connection: Any,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Get summary statistics for validation cases.
    
    Returns aggregate counts by service line and case category.
    
    Args:
        connection: Active Databricks SQL connection
        
    Returns:
        Tuple of (summary_dict, timing_dict)
    """
    sql_text = f"""
        SELECT
            COUNT(*) as total_cases,
            COUNT(DISTINCT service_line) as service_line_count,
            COUNT(DISTINCT case_category) as case_category_count,
            AVG(total_rubric_points) as avg_total_score,
            AVG(cpt_rubric_points) as avg_cpt_score,
            AVG(icd_rubric_points) as avg_icd_score,
            AVG(modifier_rubric_points) as avg_modifier_score,
            SUM(CASE WHEN total_acceptability = true THEN 1 ELSE 0 END) as acceptable_count
        FROM {VALIDATION_TABLE}
    """.strip()

    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    t1 = time.perf_counter()

    summary = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)} if raw_row else {}
    t2 = time.perf_counter()

    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": 1,
    }

    return summary, timing


async def update_case_status(
    connection: Any,
    case_id: str,
    is_constitutional_case: Optional[bool] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Update constitutional status for a case.
    
    Args:
        connection: Active Databricks SQL connection
        case_id: The case identifier
        is_constitutional_case: Optional boolean to set constitutional status
        
    Returns:
        Tuple of (updated_case, timing_dict)
    """
    # Build SET clause dynamically
    set_clauses: List[str] = []
    params: List[Any] = []
    
    if is_constitutional_case is not None:
        set_clauses.append("is_constitutional_case = ?")
        params.append(is_constitutional_case)
    
    if not set_clauses:
        # Nothing to update, return current state
        return await get_case_by_id(connection, case_id)
    
    params.append(case_id)  # For WHERE clause
    
    sql_text = f"""
        UPDATE {VALIDATION_TABLE}
        SET {', '.join(set_clauses)}
        WHERE case_id = ?
    """.strip()
    
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, params)
    t1 = time.perf_counter()
    
    # Fetch updated case
    updated_case, fetch_timing = await get_case_by_id(connection, case_id)
    t2 = time.perf_counter()
    
    timing = {
        "update_ms": round((t1 - t0) * 1000, 1),
        "fetch_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
    }
    
    return updated_case, timing


async def get_case_by_id(
    connection: Any,
    case_id: str,
) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch a single case by ID.
    
    Args:
        connection: Active Databricks SQL connection
        case_id: The case identifier
        
    Returns:
        Tuple of (case_dict or None, timing_dict)
    """
    sql_text = f"""
        SELECT
            case_id,
            is_constitutional_case
        FROM {VALIDATION_TABLE}
        WHERE case_id = ?
    """.strip()
    
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        cur.execute(sql_text, [case_id])
        cols = [d[0] for d in cur.description]
        raw_row = cur.fetchone()
    t1 = time.perf_counter()
    
    result = {cols[i]: to_jsonable(v) for i, v in enumerate(raw_row)} if raw_row else None
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
    }
    
    return result, timing

