# my-argus-app/backend/queries/exec.py
"""SQL execution utilities for PostgreSQL."""
import asyncio
from typing import Any, Dict, List, Optional
from backend.utils.json import to_jsonable


async def run_sql(conn, sql: str, params: dict = None, timeout_sec: int = 30) -> List[Dict[str, Any]]:
    """
    Execute SQL query and return list of dicts.
    Runs in thread pool to avoid blocking async event loop.
    
    Args:
        conn: PostgreSQL connection (psycopg2)
        sql: SQL query string (use %(param)s for parameterization)
        params: Dict of parameters to bind
        timeout_sec: Query timeout in seconds
    
    Returns:
        List of dicts (one per row), with JSON-safe values
    
    Example:
        results = await run_sql(conn, "SELECT * FROM tasks WHERE id = %(id)s", {"id": 123})
    """
    def _exec():
        with conn.cursor() as cur:
            if params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            
            # Handle queries that don't return results (INSERT, UPDATE, etc.)
            if cur.description is None:
                conn.commit()
                return []
            
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            
            # IMPORTANT: Commit after fetching results (for INSERT/UPDATE with RETURNING)
            conn.commit()
            
            # With RealDictCursor, rows are already dicts
            # But let's be safe and handle both cases
            result = []
            for row in rows:
                if hasattr(row, 'keys'):
                    # Already a dict-like object
                    result.append({k: to_jsonable(v) for k, v in row.items()})
                else:
                    # Tuple, convert to dict
                    result.append({cols[i]: to_jsonable(v) for i, v in enumerate(row)})
            
            return result
    
    return await asyncio.wait_for(
        asyncio.to_thread(_exec),
        timeout=timeout_sec
    )


async def run_sql_insert(conn, sql: str, params: dict = None, timeout_sec: int = 30) -> None:
    """
    Execute an INSERT/UPDATE/DELETE query (no return value).
    """
    def _exec():
        with conn.cursor() as cur:
            cur.execute(sql, params)
        conn.commit()
    
    return await asyncio.wait_for(
        asyncio.to_thread(_exec),
        timeout=timeout_sec
    )


async def run_sql_returning(conn, sql: str, params: dict = None, timeout_sec: int = 30) -> Optional[Dict[str, Any]]:
    """
    Execute an INSERT/UPDATE with RETURNING clause and return the row.
    """
    def _exec():
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            conn.commit()
            if row and hasattr(row, 'keys'):
                return {k: to_jsonable(v) for k, v in row.items()}
            return None
    
    return await asyncio.wait_for(
        asyncio.to_thread(_exec),
        timeout=timeout_sec
    )
