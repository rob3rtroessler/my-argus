# argus-app/backend/queries/em_analytics.py
"""
SQL query helpers for E/M Analytics domain.
Fetches EM billing patterns data for provider/coder analysis.
Supports multiple health systems (HFHS, MGB).
"""
from typing import Dict, Any, List, Tuple, Optional
import time


# Table mapping by health system
EM_TABLES = {
    "HFHS": "user_temp.rroessler.gold_em_aggs",
    "MGB": "user_temp.rroessler.gold_em_aggs_mgb",
}

# Benchmark table
EM_BENCHMARK_TABLE = "user_temp.rroessler.gold_em_benchmark_cms"

# Column mapping - MGB uses slightly different column names
# This maps the standardized column names to actual table columns
EM_COLUMN_MAPPING = {
    "HFHS": {
        "billing_provider_name": "billing_provider_name",
        "em_category": "em_category",
        "em_subcategory": "em_subcategory",
        "em_level": "em_level",
        "note_specialty_designation": "note_specialty_designation",
        "username": "username",
        "case_count_low": "case_count_low",
        "case_count_med": "case_count_med",
        "case_count_high": "case_count_high",
        "flag_category_conflict": "flag_category_conflict",
        "flag_subcategory_conflict": "flag_subcategory_conflict",
        "flag_level_conflict": "flag_level_conflict",
    },
    "MGB": {
        "billing_provider_name": "billing_provider_name",
        "em_category": "em_category",
        "em_subcategory": "em_subcategory",
        "em_level": "em_level",
        "note_specialty_designation": "cms_specialty",  # MGB uses cms_specialty (CMS benchmark names)
        "username": "COALESCE(NULL, 'MGB')",  # MGB doesn't have coder info
        "case_count_low": "0",       # MGB uses charge_count per level row, not split columns
        "case_count_med": "0",
        "case_count_high": "0",
        "charge_count": "charge_count",  # MGB has charge_count instead
        "flag_category_conflict": "false",  # MGB doesn't track conflicts
        "flag_subcategory_conflict": "false",
        "flag_level_conflict": "false",
    },
}


def get_table_name(health_system: str) -> str:
    """Get the table name for a health system."""
    return EM_TABLES.get(health_system, EM_TABLES["HFHS"])


def get_column(health_system: str, column: str) -> str:
    """Get the actual column name for a health system."""
    mapping = EM_COLUMN_MAPPING.get(health_system, EM_COLUMN_MAPPING["HFHS"])
    return mapping.get(column, column)


async def get_em_patterns_raw(
    connection: Any,
    health_system: str = "HFHS",
    limit: Optional[int] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch raw EM patterns data for client-side aggregation.
    
    Args:
        connection: Databricks SQL connection
        health_system: Health system to query (HFHS, MGB)
        limit: Optional row limit
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    t0 = time.perf_counter()
    
    table = get_table_name(health_system)
    limit_sql = f"LIMIT {limit}" if limit else ""
    
    # Different queries for different health systems due to schema differences
    if health_system == "MGB":
        # MGB has one row per provider+CPT with charge_count and RVU fields
        # Aggregate to provider+specialty+subcategory level, pivoting by level
        sql_text = f"""
            SELECT 
                billing_provider_name,
                em_category,
                em_subcategory,
                cms_specialty as note_specialty_designation,
                SUM(CASE WHEN em_level = 'low' THEN charge_count ELSE 0 END) as case_count_low,
                SUM(CASE WHEN em_level = 'med' THEN charge_count ELSE 0 END) as case_count_med,
                SUM(CASE WHEN em_level = 'high' THEN charge_count ELSE 0 END) as case_count_high,
                -- RVU aggregations
                SUM(charge_work_rvu) as total_work_rvu,
                SUM(charge_pe_rvu) as total_pe_rvu,
                SUM(charge_mp_rvu) as total_mp_rvu,
                SUM(charge_total_rvu) as total_rvu,
                SUM(charge_total_dollars) as total_rvu_dollars,
                MAX(conversion_factor) as conversion_factor,
                false as flag_category_conflict,
                false as flag_subcategory_conflict,
                false as flag_level_conflict,
                'MGB' as username
            FROM {table}
            GROUP BY billing_provider_name, em_category, em_subcategory, cms_specialty
            ORDER BY billing_provider_name
            {limit_sql}
        """.strip()
    else:
        # HFHS has case_count_low/med/high columns already
        username_col = get_column(health_system, "username")
        sql_text = f"""
            SELECT 
                billing_provider_name,
                em_category,
                em_subcategory,
                em_level,
                note_specialty_designation,
                case_count_low,
                case_count_med,
                case_count_high,
                flag_category_conflict,
                flag_subcategory_conflict,
                flag_level_conflict,
                {username_col} as username
            FROM {table}
            ORDER BY billing_provider_name
            {limit_sql}
        """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    
    t1 = time.perf_counter()
    
    # Convert to dicts
    rows = [dict(zip(cols, row)) for row in raw_rows]
    
    t2 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return rows, timing


async def get_em_summary_stats(
    connection: Any,
    health_system: str = "HFHS",
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """
    Fetch summary statistics for EM patterns.
    
    Args:
        connection: Databricks SQL connection
        health_system: Health system to query (HFHS, MGB)
        
    Returns:
        Tuple of (stats_dict, timing_dict)
    """
    t0 = time.perf_counter()
    
    table = get_table_name(health_system)
    
    # MGB uses different column names
    if health_system == "MGB":
        sql_text = f"""
            SELECT 
                COUNT(DISTINCT billing_provider_name) as provider_count,
                1 as coder_count,
                SUM(charge_count) as total_cases,
                SUM(CASE WHEN em_level = 'low' THEN charge_count ELSE 0 END) as total_low,
                SUM(CASE WHEN em_level = 'med' THEN charge_count ELSE 0 END) as total_med,
                SUM(CASE WHEN em_level = 'high' THEN charge_count ELSE 0 END) as total_high,
                COUNT(DISTINCT em_category) as category_count,
                COUNT(DISTINCT cms_specialty) as specialty_count
            FROM {table}
        """.strip()
    else:
        username_col = get_column(health_system, "username")
        sql_text = f"""
            SELECT 
                COUNT(DISTINCT billing_provider_name) as provider_count,
                COUNT(DISTINCT {username_col}) as coder_count,
                SUM(case_count_low + case_count_med + case_count_high) as total_cases,
                SUM(case_count_low) as total_low,
                SUM(case_count_med) as total_med,
                SUM(case_count_high) as total_high,
                COUNT(DISTINCT em_category) as category_count,
                COUNT(DISTINCT note_specialty_designation) as specialty_count
            FROM {table}
        """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        row = cur.fetchone()
    
    t1 = time.perf_counter()
    
    stats = dict(zip(cols, row)) if row else {}
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "total_ms": round((t1 - t0) * 1000, 1),
    }
    
    return stats, timing


async def get_em_filter_options(
    connection: Any,
    health_system: str = "HFHS",
) -> Tuple[Dict[str, List[str]], Dict[str, Any]]:
    """
    Fetch distinct filter options for dropdowns.
    
    Args:
        connection: Databricks SQL connection
        health_system: Health system to query (HFHS, MGB)
        
    Returns:
        Tuple of (options_dict, timing_dict)
    """
    t0 = time.perf_counter()
    
    table = get_table_name(health_system)
    
    # MGB uses cms_specialty, HFHS uses note_specialty_designation
    specialty_col = "cms_specialty" if health_system == "MGB" else "note_specialty_designation"
    
    # Get distinct categories
    cat_sql = f"""
        SELECT DISTINCT em_category
        FROM {table}
        WHERE em_category IS NOT NULL
        ORDER BY em_category
    """.strip()
    
    # Get distinct specialties
    spec_sql = f"""
        SELECT DISTINCT {specialty_col}
        FROM {table}
        WHERE {specialty_col} IS NOT NULL
        ORDER BY {specialty_col}
    """.strip()
    
    with connection.cursor() as cur:
        # Categories
        cur.execute(cat_sql)
        categories = [row[0] for row in cur.fetchall() if row[0]]
        
        # Specialties
        cur.execute(spec_sql)
        specialties = [row[0] for row in cur.fetchall() if row[0]]
    
    t1 = time.perf_counter()
    
    options = {
        "categories": categories,
        "specialties": specialties,
    }
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "total_ms": round((t1 - t0) * 1000, 1),
    }
    
    return options, timing


async def get_em_data_sources(
    connection: Any,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch available data sources (health systems) with summary stats.
    
    Args:
        connection: Databricks SQL connection
        
    Returns:
        Tuple of (sources_list, timing_dict)
    """
    t0 = time.perf_counter()
    
    sources = []
    
    # Query each table for summary stats
    for health_system, table in EM_TABLES.items():
        try:
            # MGB uses charge_count, HFHS uses case_count_low/med/high
            if health_system == "MGB":
                sql_text = f"""
                    SELECT 
                        COUNT(DISTINCT billing_provider_name) as provider_count,
                        SUM(charge_count) as case_count
                    FROM {table}
                """.strip()
            else:
                sql_text = f"""
                    SELECT 
                        COUNT(DISTINCT billing_provider_name) as provider_count,
                        SUM(case_count_low + case_count_med + case_count_high) as case_count
                    FROM {table}
                """.strip()
            
            with connection.cursor() as cur:
                cur.execute(sql_text)
                row = cur.fetchone()
                
            if row:
                sources.append({
                    "health_system": health_system,
                    "provider_count": row[0] or 0,
                    "case_count": row[1] or 0,
                })
        except Exception as e:
            # Table might not exist, skip it
            print(f"Warning: Could not query {table}: {e}")
            continue
    
    t1 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "total_ms": round((t1 - t0) * 1000, 1),
    }
    
    return sources, timing


async def get_em_benchmark(
    connection: Any,
    specialty: Optional[str] = None,
    subcategory: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch CMS benchmark data for E/M billing patterns.
    
    Args:
        connection: Databricks SQL connection
        specialty: Optional filter by CMS specialty
        subcategory: Optional filter by E/M subcategory
        
    Returns:
        Tuple of (rows, timing_dict)
    """
    t0 = time.perf_counter()
    
    # Build WHERE clause
    where_clauses = []
    if specialty:
        where_clauses.append(f"cms_specialty = '{specialty}'")
    if subcategory:
        where_clauses.append(f"em_subcategory = '{subcategory}'")
    
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    
    sql_text = f"""
        SELECT 
            cms_specialty,
            PROC_CODE as proc_code,
            em_category,
            em_subcategory,
            em_level,
            benchmark_count,
            benchmark_charges,
            benchmark_payment,
            -- RVU fields
            work_rvu,
            facility_pe_rvu,
            malpractice_rvu,
            total_rvu,
            conversion_factor,
            benchmark_work_rvu,
            benchmark_pe_rvu,
            benchmark_mp_rvu,
            benchmark_total_rvu,
            benchmark_work_dollars,
            benchmark_pe_dollars,
            benchmark_mp_dollars,
            benchmark_total_dollars,
            data_source
        FROM {EM_BENCHMARK_TABLE}
        {where_sql}
        ORDER BY cms_specialty, em_subcategory, em_level
    """.strip()
    
    with connection.cursor() as cur:
        cur.execute(sql_text)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    
    t1 = time.perf_counter()
    
    # Convert to dicts
    rows = [dict(zip(cols, row)) for row in raw_rows]
    
    t2 = time.perf_counter()
    
    timing = {
        "query_ms": round((t1 - t0) * 1000, 1),
        "serialize_ms": round((t2 - t1) * 1000, 1),
        "total_ms": round((t2 - t0) * 1000, 1),
        "row_count": len(rows),
    }
    
    return rows, timing
