# argus-app/backend/queries/curator.py
"""
SQL queries for Curator domain.

Data Sources:
  - gold_argus_curator_hierarchy  → Pre-aggregated hierarchy data (PRIMARY for Sunburst + Modal)
  - silver_fbl_recon_case_summary → Case-level data for distributions, aggregates, and sampling
  - curator_tickets               → Ticket persistence (future - currently in-memory)
"""
from typing import Dict, Any, List, Tuple, Optional
import time
import os
import json

from backend.utils.json import to_jsonable

# Catalog: 'dev' or 'prod' based on environment
CATALOG = os.environ.get("ARGUS_ENV", "dev")

# Available columns for hierarchy building
AVAILABLE_COLUMNS = [
    {
        "column_name": "health_system_code",
        "display_text": "Health System",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "service_line",
        "display_text": "Service Line",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "automation_category",
        "display_text": "Automation Category",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "case_status",
        "display_text": "Case Status",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "fbl_match_status",
        "display_text": "FBL Match Status",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "patient_gender",
        "display_text": "Gender",
        "is_phi": False,
        "is_too_detailed": False,
        "filter_type": "default",
        "loading_time": "fast",
    },
    {
        "column_name": "coder_name",
        "display_text": "Coder",
        "is_phi": False,
        "is_too_detailed": True,
        "filter_type": "search",
        "loading_time": "slow",
    },
    {
        "column_name": "date_of_service",
        "display_text": "Date of Service",
        "is_phi": False,
        "is_too_detailed": True,
        "filter_type": "date_range",
        "loading_time": "slow",
    },
]


def get_columns() -> List[Dict[str, Any]]:
    """Return available columns for hierarchy building."""
    return AVAILABLE_COLUMNS


# =============================================================================
# Distributions (for Hierarchy Builder)
# =============================================================================

async def get_distributions(
    connection: Any,
    columns: Optional[List[str]] = None,
    filters: Optional[Dict[str, List[str]]] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    limit: int = 100,
) -> Tuple[Dict[str, List[Dict[str, Any]]], Dict[str, Any]]:
    """
    Fetch value distributions for specified columns.
    Returns { column_name: [{ value, count, percentage }, ...] }
    """
    table = f"{CATALOG}.feedback_loop.silver_fbl_recon_case_summary"
    
    # Default to all available columns if none specified
    if not columns:
        columns = [c["column_name"] for c in AVAILABLE_COLUMNS if not c["is_too_detailed"]]
    
    # Build WHERE clause
    where_clauses: List[str] = []
    params: List[Any] = []
    
    if date_from:
        where_clauses.append("date_of_service >= TO_DATE(?)")
        params.append(date_from)
    
    if date_to:
        where_clauses.append("date_of_service <= TO_DATE(?)")
        params.append(date_to)
    
    if filters:
        for col, values in filters.items():
            if values and len(values) > 0:
                placeholders = ",".join(["?"] * len(values))
                where_clauses.append(f"UPPER({col}) IN ({placeholders})")
                params.extend([v.upper() if isinstance(v, str) else v for v in values])
    
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    
    t0 = time.perf_counter()
    distributions = {}
    total_count = 0
    
    def _exec():
        nonlocal total_count
        with connection.cursor() as cursor:
            # Get total count
            total_query = f"SELECT COUNT(*) as cnt FROM {table} {where_sql}"
            cursor.execute(total_query, params)
            row = cursor.fetchone()
            total_count = row[0] if row else 0
            
            # Get distribution for each column
            result = {}
            for col in columns:
                dist_query = f"""
                    SELECT {col} as value, COUNT(*) as count
                    FROM {table}
                    {where_sql}
                    GROUP BY {col}
                    HAVING {col} IS NOT NULL
                    ORDER BY count DESC
                    LIMIT {limit}
                """
                cursor.execute(dist_query, params)
                rows = cursor.fetchall()
                
                col_total = sum(r[1] for r in rows)
                result[col] = [
                    {
                        "value": str(r[0]) if r[0] is not None else None,
                        "count": int(r[1]),
                        "percentage": round((r[1] / col_total * 100) if col_total > 0 else 0, 2),
                    }
                    for r in rows
                ]
            
            return result
    
    import asyncio
    distributions = await asyncio.to_thread(_exec)
    
    query_ms = (time.perf_counter() - t0) * 1000
    
    timing = {
        "query_ms": round(query_ms, 2),
        "serialize_ms": 0,
        "total_ms": round(query_ms, 2),
        "row_count": sum(len(v) for v in distributions.values()),
    }
    
    metadata = {
        "total_cases": total_count,
        "columns_included": columns,
        "filters_applied": filters or {},
    }
    
    return distributions, metadata, timing


# =============================================================================
# Aggregate (for Sunburst)
# =============================================================================

async def get_aggregate(
    connection: Any,
    group_by: List[str],
    filters: Optional[Dict[str, List[str]]] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    limit: int = 10000,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch hierarchical aggregated data for sunburst visualization.
    Returns rows with group_by columns + case_count.
    """
    table = f"{CATALOG}.feedback_loop.silver_fbl_recon_case_summary"
    
    # Build WHERE clause
    where_clauses: List[str] = []
    params: List[Any] = []
    
    if date_from:
        where_clauses.append("date_of_service >= TO_DATE(?)")
        params.append(date_from)
    
    if date_to:
        where_clauses.append("date_of_service <= TO_DATE(?)")
        params.append(date_to)
    
    if filters:
        for col, values in filters.items():
            if values and len(values) > 0:
                placeholders = ",".join(["?"] * len(values))
                where_clauses.append(f"UPPER({col}) IN ({placeholders})")
                params.extend([v.upper() if isinstance(v, str) else v for v in values])
    
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    
    # Build GROUP BY
    select_cols = ", ".join(group_by)
    group_by_cols = ", ".join(group_by)
    
    sql = f"""
        SELECT {select_cols}, COUNT(*) as case_count
        FROM {table}
        {where_sql}
        GROUP BY {group_by_cols}
        ORDER BY case_count DESC
        LIMIT {limit}
    """
    
    t0 = time.perf_counter()
    
    def _exec():
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            cols = [d[0] for d in cursor.description]
            rows = cursor.fetchall()
            return [
                {cols[i]: to_jsonable(v) for i, v in enumerate(row)}
                for row in rows
            ]
    
    import asyncio
    data = await asyncio.to_thread(_exec)
    
    query_ms = (time.perf_counter() - t0) * 1000
    
    timing = {
        "query_ms": round(query_ms, 2),
        "serialize_ms": 0,
        "total_ms": round(query_ms, 2),
        "row_count": len(data),
    }
    
    metadata = {
        "group_by": group_by,
        "filters_applied": filters or {},
        "total_rows": len(data),
    }
    
    return data, metadata, timing


# =============================================================================
# Hierarchy (from Gold Table v2 - FLAT granular aggregation)
# =============================================================================

# Gold table v2 - REQUIRED, no fallbacks
GOLD_TABLE_V2 = "user_temp.rroessler.gold_argus_curator_hierarchy_v2"

# All dimensions available for hierarchy building
# Users can pick any subset and reorder them dynamically
HIERARCHY_DIMS = [
    "health_system_code",
    "service_line",
    "case_status",
    "automation_category",
    "automation_eligible",
    "fbl_match_status",
    "pre_prediction_process_reason",
    "ml_pipeline_version",
    "flag_fbl_scit_procedures_match",
    "flag_fbl_scit_diagnoses_match",
]


async def get_hierarchy(
    connection: Any,
    level: int = 0,  # Deprecated - kept for API compatibility, ignored
    filters: Optional[Dict[str, List[str]]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch pre-aggregated hierarchy data from gold_argus_curator_hierarchy_v2.
    
    v2 DESIGN:
    Returns FLAT data with ALL dimension columns. The frontend groups this
    data dynamically in whatever order the user chooses in the Hierarchy Builder.
    
    NO FALLBACKS - fails hard if v2 table doesn't exist.
    
    Args:
        level: DEPRECATED - ignored. Kept for API compatibility.
        filters: Dimension filters to apply (e.g., {"health_system_code": ["HSA"]})
    
    Returns:
        List of flat nodes with all dimension columns + case_count + preview_uci_list.
        Frontend uses d3.group() to build any hierarchy tree from this data.
    
    Raises:
        Exception: If gold table v2 doesn't exist or query fails.
    """
    import logging
    logger = logging.getLogger(__name__)
    
    t0 = time.perf_counter()
    
    def _exec():
        # Build WHERE clause
        where_clauses = []
        params = []
        
        if filters:
            for col, values in filters.items():
                if col in HIERARCHY_DIMS and values and len(values) > 0:
                    placeholders = ",".join(["?"] * len(values))
                    where_clauses.append(f"UPPER({col}) IN ({placeholders})")
                    params.extend([v.upper() if isinstance(v, str) else v for v in values])
        
        where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        dim_cols = ", ".join(HIERARCHY_DIMS)
        
        # Query with only columns we're sure exist
        # Optional columns will be handled with defaults
        sql = f"""
            SELECT 
                {dim_cols},
                case_count,
                preview_uci_list
            FROM {GOLD_TABLE_V2}
            {where_sql}
            ORDER BY case_count DESC
        """
        
        logger.info(f"[Curator] get_hierarchy SQL: {sql[:200]}...")
        
        with connection.cursor() as cursor:
            try:
                cursor.execute(sql, params)
            except Exception as e:
                logger.error(f"[Curator] get_hierarchy QUERY FAILED: {e}")
                raise
            
            cols = [d[0] for d in cursor.description]
            logger.info(f"[Curator] get_hierarchy columns returned: {cols}")
            
            rows = cursor.fetchall()
            logger.info(f"[Curator] get_hierarchy fetched {len(rows)} rows")
            
            nodes = []
            for row in rows:
                node = {}
                for i, col_name in enumerate(cols):
                    val = row[i]
                    # Handle array columns (may be numpy arrays from Databricks)
                    if col_name in ("preview_uci_list", "preview_order_filler_numbers"):
                        if val is None:
                            node[col_name] = []
                        elif hasattr(val, 'tolist'):
                            # numpy array
                            node[col_name] = val.tolist()
                        elif isinstance(val, (list, tuple)):
                            node[col_name] = list(val)
                        else:
                            node[col_name] = []
                    elif col_name == "top_codesets_json" and val:
                        try:
                            node[col_name] = json.loads(val) if isinstance(val, str) else val
                        except (json.JSONDecodeError, TypeError):
                            node[col_name] = []
                    else:
                        node[col_name] = to_jsonable(val)
                
                # Add defaults for optional columns not in query
                if "preview_order_filler_numbers" not in node:
                    node["preview_order_filler_numbers"] = []
                if "top_codesets_json" not in node:
                    node["top_codesets_json"] = []
                
                nodes.append(node)
            
            return nodes
    
    import asyncio
    
    # Execute query - NO FALLBACKS, fail hard
    try:
        nodes = await asyncio.to_thread(_exec)
    except Exception as e:
        logger.error(f"[Curator] get_hierarchy FAILED: {e}")
        raise
    
    query_ms = (time.perf_counter() - t0) * 1000
    
    # Calculate totals for metadata
    total_cases = sum(n.get("case_count", 0) for n in nodes) if nodes else 0
    
    metadata = {
        "total_nodes": len(nodes),
        "total_cases": total_cases,
        "hierarchy_dimensions": HIERARCHY_DIMS,
        "filters_applied": filters or {},
        "query_ms": round(query_ms, 2),
        "source": "gold_table_v2",
        "table": GOLD_TABLE_V2,
    }
    
    logger.info(f"[Curator] get_hierarchy SUCCESS: {len(nodes)} nodes, {total_cases} cases in {query_ms:.2f}ms")
    
    return nodes, metadata


# =============================================================================
# Cases (for Case List sampling)
# =============================================================================

async def get_cases(
    connection: Any,
    filters: Optional[Dict[str, List[str]]] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
    limit: int = 100,
    offset: int = 0,
    sample_random: bool = False,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch case-level data for the case list tile.
    Supports pagination and random sampling.
    """
    table = f"{CATALOG}.feedback_loop.silver_fbl_recon_case_summary"
    
    # Build WHERE clause
    where_clauses: List[str] = []
    params: List[Any] = []
    
    if date_from:
        where_clauses.append("date_of_service >= TO_DATE(?)")
        params.append(date_from)
    
    if date_to:
        where_clauses.append("date_of_service <= TO_DATE(?)")
        params.append(date_to)
    
    if filters:
        for col, values in filters.items():
            if values and len(values) > 0:
                placeholders = ",".join(["?"] * len(values))
                where_clauses.append(f"UPPER({col}) IN ({placeholders})")
                params.extend([v.upper() if isinstance(v, str) else v for v in values])
    
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    
    # Order: random sampling or default order
    order_by = "RAND()" if sample_random else "date_of_service DESC, case_id"
    
    # Select useful columns for display (expanded for case list & modal)
    select_cols = """
        case_id,
        uci,
        universal_case_id,
        health_system_code,
        service_line,
        automation_category,
        case_status,
        date_of_service,
        automation_eligible,
        fbl_match_status,
        exam_description,
        patient_name,
        patient_gender,
        coder_name,
        notes,
        procedure_list_cmx_scit,
        procedure_list_fbl,
        diagnosis_list_scit,
        diagnosis_list_fbl,
        modifier_list_fbl,
        modifier_list_cmx_scit,
        post_prediction_process_reason
    """
    
    sql = f"""
        SELECT {select_cols}
        FROM {table}
        {where_sql}
        ORDER BY {order_by}
        LIMIT {limit}
        OFFSET {offset}
    """
    
    # Count query for pagination
    count_sql = f"SELECT COUNT(*) as cnt FROM {table} {where_sql}"
    
    t0 = time.perf_counter()
    
    def _exec():
        with connection.cursor() as cursor:
            # Get total count
            cursor.execute(count_sql, params)
            total = cursor.fetchone()[0]
            
            # Get cases
            cursor.execute(sql, params)
            cols = [d[0] for d in cursor.description]
            rows = cursor.fetchall()
            cases = [
                {cols[i]: to_jsonable(v) for i, v in enumerate(row)}
                for row in rows
            ]
            
            return cases, total
    
    import asyncio
    cases, total = await asyncio.to_thread(_exec)
    
    query_ms = (time.perf_counter() - t0) * 1000
    
    timing = {
        "query_ms": round(query_ms, 2),
        "serialize_ms": 0,
        "total_ms": round(query_ms, 2),
        "row_count": len(cases),
    }
    
    pagination = {
        "total": total,
        "limit": limit,
        "offset": offset,
        "has_more": offset + len(cases) < total,
    }
    
    return cases, pagination, timing

