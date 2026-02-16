# argus-app/backend/queries/em_patterns.py
"""
SQL query helpers for EM Patterns domain.
"""
from typing import Dict, Any, List, Tuple, Optional
from databricks import sql as dbsql
import time

from backend.utils.json import to_jsonable


async def get_em_patterns(
    connection: Any,  # dbsql connection (no public type available)
    provider: Optional[str] = None,
    limit: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Execute EM patterns query and return rows + timing metadata.
    
    Args:
        connection: Active Databricks SQL connection
        provider: Optional provider name filter (case-insensitive)
        limit: Optional row limit
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = []
    params: List[Any] = []

    if provider:
        where_clauses.append("upper(billing_provider_name) = upper(?)")
        params.append(provider)

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    limit_sql = f"LIMIT {limit}" if limit else ""

    sql_text = f"""
        SELECT
            billing_provider_name,
            em_category,
            em_subcategory,
            em_level,
            note_specialty_designation,
            username,
            procedure_code,
            flag_category_conflict,
            flag_subcategory_conflict,
            flag_level_conflict,
            case_count_low,
            case_count_med,
            case_count_high,
            process_instance_guids,
            diagnosis_codes
        FROM user_temp.rroessler.gold_em_aggs
        {where_sql}
        {limit_sql}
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


async def get_em_patterns_by_provider(
    connection: Any,  # dbsql connection (no public type available)
    health_system: Optional[str] = None,
    provider_id: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Execute EM patterns by provider query and return rows + timing metadata.
    
    Args:
        connection: Active Databricks SQL connection
        health_system: Optional health system filter (case-insensitive LIKE)
        provider_id: Optional provider ID filter (case-insensitive equality)
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    where_clauses: List[str] = []
    params: List[Any] = []

    if health_system:
        where_clauses.append("upper(billing_provider_name) LIKE upper(?)")
        params.append(f"%{health_system}%")

    if provider_id:
        where_clauses.append("upper(billing_provider_name) = upper(?)")
        params.append(provider_id)

    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""

    sql_text = f"""
        SELECT
            billing_provider_name,
            txn_count,
            txn_low,
            txn_med,
            txn_high,
            avg_severity_txn,
            pct_low_txn,
            pct_med_txn,
            pct_high_txn,
            high_minus_low_txn,
            high_over_low_ratio_txn
        FROM user_temp.rroessler.hfhs_em_patterns_by_provider
        {where_sql}
        ORDER BY txn_count DESC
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

    return rows, timing, sql_text, params

