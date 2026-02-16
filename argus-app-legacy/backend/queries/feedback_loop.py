# argus-app/backend/queries/feedback_loop.py
"""
SQL queries for Feedback Loop (FBL) domain.

Data Sources:
  - gold_fbl_batch_summary    (VIEW)  → Batch-level aggregations
  - gold_fbl_codeset_detail   (TABLE) → Labelset-level aggregations  
  - silver_fbl_recon_case_summary     → Case-level raw data
"""
from typing import Dict, Any, List, Tuple, Optional
import time
import os

from backend.utils.json import to_jsonable

# Catalog: 'dev' or 'prod' based on environment
CATALOG = os.environ.get("ARGUS_ENV", "dev")


# =============================================================================
# Ingestion History (Batch-Level)
# =============================================================================

async def get_ingestion_history(
    connection: Any,
    hs: Optional[List[str]] = None,
    sl: Optional[List[str]] = None,
    ifd_start: Optional[str] = None,
    ifd_end: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch batch-level summary from gold_fbl_batch_summary view.
    
    Returns per-batch rows with:
      - health_system_code, service_line, _input_file_date, case_status
      - total_count + 8 mutually exclusive match category counts
    """
    table = f"{CATALOG}.feedback_loop.gold_fbl_batch_summary"
    
    where_clauses: List[str] = []
    params: List[Any] = []
    
    if hs:
        placeholders = ",".join(["?"] * len(hs))
        where_clauses.append(f"UPPER(health_system_code) IN ({placeholders})")
        params.extend([h.upper() for h in hs])
    
    if sl:
        placeholders = ",".join(["?"] * len(sl))
        where_clauses.append(f"UPPER(service_line) IN ({placeholders})")
        params.extend([s.upper() for s in sl])
    
    if ifd_start:
        where_clauses.append("_input_file_date >= TO_DATE(?)")
        params.append(ifd_start)
    
    if ifd_end:
        where_clauses.append("_input_file_date <= TO_DATE(?)")
        params.append(ifd_end)
    
    where_sql = f"WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
    
    sql = f"""
        SELECT * FROM {table}
        {where_sql}
        ORDER BY health_system_code, service_line, _input_file_date DESC, case_status
    """.strip()
    
    return await _execute_query(connection, sql, params)


# =============================================================================
# Codeset Summary (Labelset-Level, Codeset Explorer)
# =============================================================================

async def get_codeset_summary(
    connection: Any,
    hs: str,
    sl: str,
    match_category: Optional[str] = None,
    batch_dates: Optional[List[str]] = None,
    limit: int = 10000,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch labelset-level aggregations from gold_fbl_codeset_detail table.
    
    When match_category is provided (e.g., 'manual_cpt_match_picd_match_icds_match'):
      - CTE finds labelsets where that category count > 0
      - Returns FULL breakdown for those labelsets (all auto + manual categories)
    
    Returns per-labelset rows with:
      - fbl_procedures, fbl_diagnoses, health_system_code, service_line
      - total_count, auto_total, manual_total
      - 16 category columns (8 auto + 8 manual)
    """
    table = f"{CATALOG}.feedback_loop.gold_fbl_codeset_detail"
    
    # Base filters
    where_clauses = [
        "UPPER(health_system_code) = UPPER(?)",
        "UPPER(service_line) = UPPER(?)",
    ]
    params: List[Any] = [hs, sl]
    
    if batch_dates:
        placeholders = ",".join(["?"] * len(batch_dates))
        where_clauses.append(f"_input_file_date IN ({placeholders})")
        params.extend(batch_dates)
    
    # SELECT columns (no alias for simple queries)
    select_cols = _build_codeset_select_columns(aliased=False)
    select_cols_aliased = _build_codeset_select_columns(aliased=True)
    
    # Build query based on match_category
    if match_category:
        cat_case_status, category_column = _parse_match_category(match_category)
        
        if cat_case_status and category_column:
            # CTE: find labelsets with this pattern, then get FULL breakdown
            where_sql = " AND ".join(where_clauses)
            
            sql = f"""
                WITH target_labelsets AS (
                    SELECT DISTINCT procedure_list_fbl, diagnosis_list_fbl
                    FROM {table}
                    WHERE {where_sql}
                      AND UPPER(case_status) = UPPER('{cat_case_status}')
                      AND {category_column} > 0
                )
                SELECT {select_cols_aliased}
                FROM {table} t
                INNER JOIN target_labelsets tl 
                    ON t.procedure_list_fbl = tl.procedure_list_fbl 
                    AND t.diagnosis_list_fbl = tl.diagnosis_list_fbl
                WHERE UPPER(t.health_system_code) = UPPER(?)
                  AND UPPER(t.service_line) = UPPER(?)
                  {f"AND t._input_file_date IN ({','.join(['?'] * len(batch_dates))})" if batch_dates else ""}
                GROUP BY t.procedure_list_fbl, t.diagnosis_list_fbl, t.health_system_code, t.service_line
                ORDER BY total_count DESC
                LIMIT {limit}
            """.strip()
            
            # Params: CTE uses original params, main query needs hs, sl, [batch_dates]
            params = params + [hs, sl] + (batch_dates if batch_dates else [])
        else:
            # Invalid match_category format, return all labelsets
            sql = _build_simple_codeset_query(table, select_cols, where_clauses, limit)
    else:
        # No filtering, return all labelsets
        sql = _build_simple_codeset_query(table, select_cols, where_clauses, limit)
    
    return await _execute_query(connection, sql, params)


# =============================================================================
# Thresholds (for confidence contextualization)
# =============================================================================

async def get_thresholds(
    connection: Any,
    hs: str,
    sl: str,
    category: Optional[str] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch threshold configuration for CPT and ICD confidence contextualization.
    
    Args:
        hs: Health system code (e.g., 'SANFHS')
        sl: Service line (e.g., 'Radiology')
        category: Automation category (e.g., 'MR', 'IR') - optional filter
    
    Returns rows with:
      - health_system, service_line, category, label_type
      - thresholds_struct: JSON containing thresholds_by_version and application_targets
    """
    table = f"{CATALOG}.argus.gold_thresholds"
    
    where_clauses = [
        "UPPER(health_system) = UPPER(?)",
        "UPPER(service_line) = UPPER(?)",
    ]
    params = [hs, sl]
    
    if category:
        where_clauses.append("UPPER(category) = UPPER(?)")
        params.append(category)
    
    where_sql = " AND ".join(where_clauses)
    
    sql = f"""
        SELECT 
            health_system,
            service_line,
            category,
            label_type,
            thresholds_struct
        FROM {table}
        WHERE {where_sql}
    """.strip()
    
    return await _execute_query(connection, sql, params)


# =============================================================================
# Codeset Detail (Case-Level)
# =============================================================================

async def get_codeset_detail(
    connection: Any,
    hs: str,
    sl: str,
    cpt: str,
    icd: str,
    batch_dates: List[str],
    case_status: str = "Manual",
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Fetch case-level data for a specific CPT+ICD combination.
    Used for prediction confidence distributions in Codeset Detail tile.
    
    Maintains exact order matching (same as Explorer's GROUP BY).
    Normalizes format to handle URL encoding variations.
    """
    table = f"{CATALOG}.feedback_loop.silver_fbl_recon_case_summary"
    
    # Normalize format: parse and rejoin to ensure consistent "code1, code2" format
    # This handles URL encoding issues (+, %20, etc.)
    cpt_normalized = ', '.join([c.strip() for c in cpt.split(',')])
    icd_normalized = ', '.join([c.strip() for c in icd.split(',')])
    
    # Build batch dates filter
    batch_placeholders = ', '.join(['?' for _ in batch_dates])
    
    # Use exact string matching with normalized format
    # Order is preserved to match Explorer's GROUP BY behavior
    sql = f"""
        SELECT 
            health_system_code, service_line, automation_category, automation_eligible,
            order_filler_number, ml_pipeline_version,
            procedure_list_fbl, procedure_list_cmx_scit,
            diagnosis_list_fbl, diagnosis_list_scit,
            ml_cpt_confidence, ml_icd_confidence,
            post_prediction_process_reason, pre_prediction_process_reason,
            date_of_service,
            _input_file_date
        FROM {table}
        WHERE UPPER(health_system_code) = UPPER(?)
          AND UPPER(service_line) = UPPER(?)
          AND UPPER(case_status) = UPPER(?)
          AND array_join(procedure_list_fbl, ', ') = ?
          AND array_join(diagnosis_list_fbl, ', ') = ?
          AND _input_file_date IN ({batch_placeholders})
          AND fbl_match_status = 'MATCH'
    """.strip()
    
    params = [hs, sl, case_status, cpt_normalized, icd_normalized] + batch_dates
    
    return await _execute_query(connection, sql, params)


# =============================================================================
# Helper Functions
# =============================================================================

def _parse_match_category(category: str) -> Tuple[Optional[str], Optional[str]]:
    """
    Parse match_category into (case_status, column_name).
    
    Input:  'manual_cpt_match_picd_miss_icds_match'
    Output: ('Manual', 'cpt_match_picd_miss_icds_match_count')
    """
    if not category:
        return None, None
    
    parts = category.lower().split('_')
    if len(parts) < 7:
        return None, None
    
    case_status = 'Automated' if parts[0] == 'auto' else 'Manual'
    column_name = f"cpt_{parts[2]}_picd_{parts[4]}_icds_{parts[6]}_count"
    
    return case_status, column_name


def _build_codeset_select_columns(aliased: bool = False) -> str:
    """Build SELECT columns for codeset summary query."""
    t = "t." if aliased else ""
    
    return f"""
        array_join({t}procedure_list_fbl, ', ') as fbl_procedures,
        array_join({t}diagnosis_list_fbl, ', ') as fbl_diagnoses,
        {t}health_system_code,
        {t}service_line,
        MAX({t}automation_category) as automation_category,
        
        SUM({t}total_count) as total_count,
        
        -- Automated breakdown
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}total_count ELSE 0 END) as auto_total,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_match_picd_match_icds_match_count ELSE 0 END) as auto_cpt_match_picd_match_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_match_picd_miss_icds_match_count ELSE 0 END) as auto_cpt_match_picd_miss_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_match_picd_match_icds_miss_count ELSE 0 END) as auto_cpt_match_picd_match_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_match_picd_miss_icds_miss_count ELSE 0 END) as auto_cpt_match_picd_miss_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_miss_picd_match_icds_match_count ELSE 0 END) as auto_cpt_miss_picd_match_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_miss_picd_miss_icds_match_count ELSE 0 END) as auto_cpt_miss_picd_miss_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_miss_picd_match_icds_miss_count ELSE 0 END) as auto_cpt_miss_picd_match_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'AUTOMATED' THEN {t}cpt_miss_picd_miss_icds_miss_count ELSE 0 END) as auto_cpt_miss_picd_miss_icds_miss,
        
        -- Manual breakdown
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}total_count ELSE 0 END) as manual_total,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_match_picd_match_icds_match_count ELSE 0 END) as manual_cpt_match_picd_match_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_match_picd_miss_icds_match_count ELSE 0 END) as manual_cpt_match_picd_miss_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_match_picd_match_icds_miss_count ELSE 0 END) as manual_cpt_match_picd_match_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_match_picd_miss_icds_miss_count ELSE 0 END) as manual_cpt_match_picd_miss_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_miss_picd_match_icds_match_count ELSE 0 END) as manual_cpt_miss_picd_match_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_miss_picd_miss_icds_match_count ELSE 0 END) as manual_cpt_miss_picd_miss_icds_match,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_miss_picd_match_icds_miss_count ELSE 0 END) as manual_cpt_miss_picd_match_icds_miss,
        SUM(CASE WHEN UPPER({t}case_status) = 'MANUAL' THEN {t}cpt_miss_picd_miss_icds_miss_count ELSE 0 END) as manual_cpt_miss_picd_miss_icds_miss
    """


def _build_simple_codeset_query(table: str, select_cols: str, where_clauses: List[str], limit: int) -> str:
    """Build simple codeset query without CTE filtering."""
    where_sql = " AND ".join(where_clauses)
    return f"""
        SELECT {select_cols}
        FROM {table}
        WHERE {where_sql}
        GROUP BY procedure_list_fbl, diagnosis_list_fbl, health_system_code, service_line
        ORDER BY total_count DESC
        LIMIT {limit}
    """.strip()


async def _execute_query(
    connection: Any, 
    sql: str, 
    params: List[Any]
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """Execute SQL query and return (rows, timing_dict)."""
    t0 = time.perf_counter()
    with connection.cursor() as cur:
        if params:
            cur.execute(sql, params)
        else:
            cur.execute(sql)
        cols = [d[0] for d in cur.description]
        raw_rows = cur.fetchall()
    t1 = time.perf_counter()
    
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
