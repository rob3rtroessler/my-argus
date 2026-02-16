# my-argus-app/backend/dependencies.py
"""
FastAPI dependencies for authentication and database connections.

Simplified for personal use - no complex RBAC.
Supports both:
- App mode: OBO token from Databricks Apps
- Local mode: PAT token from environment
"""
import os
import contextlib
from typing import AsyncGenerator
from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel
from databricks import sql as dbsql


class User(BaseModel):
    """Current user info."""
    email: str
    mode: str  # "app" | "local"


def _host() -> str:
    """Get Databricks host from env."""
    h = (os.getenv("DATABRICKS_HOST") or os.getenv("DATABRICKS_WORKSPACE_URL") or "").strip().rstrip("/")
    if not h:
        raise RuntimeError("Missing DATABRICKS_HOST environment variable")
    if not h.startswith(("http://", "https://")):
        h = "https://" + h
    return h


def _http_path() -> str:
    """Get Databricks SQL Warehouse HTTP path from env."""
    p = (os.getenv("DATABRICKS_HTTP_PATH") or os.getenv("DATABRICKS_SQL_HTTP_PATH") or "").strip()
    if not p:
        raise RuntimeError("Missing DATABRICKS_HTTP_PATH environment variable")
    return p


async def get_auth_token(req: Request) -> dict:
    """
    Extract authentication token.
    
    - App mode: Uses OBO token from X-Forwarded-Access-Token header
    - Local mode: Uses PAT from DATABRICKS_TOKEN env var
    """
    # Check for OBO token (Databricks Apps mode)
    obo = req.headers.get("X-Forwarded-Access-Token")
    if obo:
        return {"mode": "app", "token": obo}
    
    # Fall back to PAT (local development mode)
    pat = os.getenv("DATABRICKS_TOKEN")
    if pat:
        return {"mode": "local", "token": pat}
    
    raise HTTPException(401, "Missing authentication token")


async def get_current_user(
    req: Request,
    auth: dict = Depends(get_auth_token),
) -> User:
    """
    Get current user info.
    
    - App mode: Extract from X-Forwarded-* headers
    - Local mode: Use configured email or default
    """
    if auth["mode"] == "app":
        email = req.headers.get("X-Forwarded-Email", "unknown@local")
    else:
        # Local dev - use env var or default
        email = os.getenv("LOCAL_USER_EMAIL", "developer@local")
    
    print(f"[AUTH] User: {email}, Mode: {auth['mode']}")
    
    return User(email=email, mode=auth["mode"])


async def get_db_connection(
    auth: dict = Depends(get_auth_token),
) -> AsyncGenerator:
    """
    Yield a Databricks SQL connection with auto-cleanup.
    
    Connection is created per-request and closed after response.
    """
    host = _host()
    http_path = _http_path()
    
    conn = dbsql.connect(
        server_hostname=host.replace("https://", "").replace("http://", ""),
        http_path=http_path,
        access_token=auth["token"]
    )
    try:
        yield conn
    finally:
        with contextlib.suppress(Exception):
            conn.close()
