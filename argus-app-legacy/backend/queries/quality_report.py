"""
Quality Report Query Functions

Fetches case data from the sampled cases table for customer-facing reports.
Uses the same schema as coding_quality but queries a different table.

NOTE: This module is SEPARATE from coding_quality - it queries a different table
for customer-facing reports (sampled cases vs full cases).
"""

import time
from typing import Any, Dict, List, Optional, Tuple

from backend.utils.json import to_jsonable


# Table for customer-facing quality reports (sampled cases)
QUALITY_REPORT_TABLE = "dev.argus.silver_coding_quality_sampled_cases"


async def get_rule_ids(
    connection: Any,
    health_system: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Get list of available rule IDs from the SAMPLED CASES table.
    
    This is separate from coding_quality.get_rule_ids which queries the full table.
    Only returns rule IDs that exist in the sampled cases table.
    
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
        FROM {QUALITY_REPORT_TABLE}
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


async def get_sampled_cases(
    connection: Any,
    rule_id: str,
    health_system: Optional[str] = None,
    limit: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch sampled cases for a specific rule ID from the quality report table.
    
    Args:
        connection: Active Databricks SQL connection
        rule_id: Rule ID to filter cases (required)
        health_system: Optional health system filter
        limit: Optional row limit
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = ["rule_id = ?"]
    params: List[Any] = [rule_id]

    if health_system:
        where_clauses.append("health_system = ?")
        params.append(health_system)

    where_clause = " AND ".join(where_clauses)
    limit_sql = f"LIMIT {limit}" if limit else ""

    # Same columns as coding_quality - schema is identical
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
        FROM {QUALITY_REPORT_TABLE}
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

