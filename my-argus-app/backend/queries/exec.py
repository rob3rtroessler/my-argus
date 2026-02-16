# my-argus-app/backend/queries/exec.py
"""SQL execution utilities for Databricks."""
import asyncio
from backend.utils.json import to_jsonable


async def run_sql(conn, sql: str, params: dict = None, timeout_sec: int = 30):
    """
    Execute SQL query and return list of dicts.
    Runs in thread pool to avoid blocking async event loop.
    
    Args:
        conn: Databricks SQL connection
        sql: SQL query string (use :param for parameterization)
        params: Dict of parameters to bind
        timeout_sec: Query timeout in seconds
    
    Returns:
        List of dicts (one per row), with JSON-safe values
    
    Example:
        results = await run_sql(conn, "SELECT * FROM my_argus.buckets WHERE id = :id", {"id": "work"})
    """
    def _exec():
        with conn.cursor() as cur:
            if params:
                cur.execute(sql, params)
            else:
                cur.execute(sql)
            
            # Handle queries that don't return results (INSERT, UPDATE, etc.)
            if cur.description is None:
                return []
            
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
            
            # Convert to dicts and make JSON-safe
            return [
                {cols[i]: to_jsonable(v) for i, v in enumerate(row)}
                for row in rows
            ]
    
    return await asyncio.wait_for(
        asyncio.to_thread(_exec),
        timeout=timeout_sec
    )
