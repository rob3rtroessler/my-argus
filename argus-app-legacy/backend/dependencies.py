# argus-app/backend/dependencies.py
import os
import contextlib
from typing import AsyncGenerator
from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel
from databricks import sql as dbsql
from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

class User(BaseModel):
    email: str
    role: str  # "admin" | "analyst" | "customer" | "data_scientist"
    mode: str  # "app" | "local"
    groups: list[str]  # Raw Databricks groups
    effective_scope: dict  # e.g., {"health_system": "HFHS"}

# Group -> Role mapping with priority (highest privilege wins)
ROLE_MAPPING = {
    "external": "customer",           # External customers
    "Data Science": "data_scientist", # Special access
    "unity-admins": "admin",          # Admins
    "admins": "admin",                # Admins (alternative group name)
    "users": "analyst",               # Default internal
}

# Role priority (highest to lowest privilege)
ROLE_PRIORITY = ["admin", "data_scientist", "analyst", "customer"]

def _host() -> str:
    """Get Databricks host from env."""
    h = (os.getenv("DATABRICKS_HOST") or os.getenv("DATABRICKS_WORKSPACE_URL") or "").strip().rstrip("/")
    if not h:
        raise RuntimeError("Missing DATABRICKS_HOST")
    if not h.startswith(("http://", "https://")):
        h = "https://" + h
    return h

def _http_path() -> str:
    """Get Databricks SQL Warehouse HTTP path from env."""
    p = (os.getenv("DATABRICKS_HTTP_PATH") or os.getenv("DATABRICKS_SQL_HTTP_PATH") or "").strip()
    if not p:
        raise RuntimeError("Missing DATABRICKS_HTTP_PATH")
    return p

async def get_auth_token(req: Request) -> dict:
    """Extract OBO token (app mode) or PAT (local mode)."""
    obo = req.headers.get("X-Forwarded-Access-Token")
    if obo:
        return {"mode": "app", "token": obo}
    pat = os.getenv("DATABRICKS_TOKEN")
    if pat:
        return {"mode": "local", "token": pat}
    raise HTTPException(401, "Missing authentication token")

async def get_current_user(
    req: Request,
    auth: dict = Depends(get_auth_token),
) -> User:
    """
    Parse user from token/headers and compute effective scope.
    
    - App mode: Extract user info from X-Forwarded-* headers
    - Local mode: Fetch real user info from Databricks using PAT token
    """
    # Set auth mode in request state for routes to access
    req.state.auth_mode = auth["mode"]
    
    host = _host()
    
    # Extract user info based on mode
    if auth["mode"] == "app":
        # App mode: Extract from Databricks forwarded headers
        email = req.headers.get("X-Forwarded-Email", "unknown@cmx.com")
        user_name = req.headers.get("X-Forwarded-User", "unknown")
        # Groups might come in X-Forwarded-Groups (comma-separated)
        groups_header = req.headers.get("X-Forwarded-Groups", "")
        groups = [g.strip() for g in groups_header.split(",") if g.strip()] if groups_header else ["users"]
    else:
        # Local mode: Fetch REAL user info from Databricks using PAT token
        try:
            w = WorkspaceClient(config=Config(host=host, token=auth["token"]))
            me_data = w.current_user.me()
            
            # Extract email
            email = me_data.user_name or me_data.emails[0].value if me_data.emails else "unknown@cmx.com"
            user_name = me_data.display_name or me_data.user_name or "unknown"
            
            # Extract group names from the groups list
            groups = [g.display for g in (me_data.groups or []) if g.display]
            
            # If no groups found, default to "users" for internal access
            if not groups:
                groups = ["users"]
                
        except Exception as e:
            print(f"[AUTH] Warning: Could not fetch user from Databricks: {e}")
            # Fallback if API call fails
            email = "local-fallback@cmx.com"
            user_name = "local-fallback"
            groups = ["users"]
    
    # Map groups to role using ROLE_MAPPING (highest priority wins)
    # Collect all roles that the user's groups map to
    mapped_roles = []
    for group in groups:
        if group in ROLE_MAPPING:
            mapped_roles.append(ROLE_MAPPING[group])
    
    # Determine final role based on priority (admin > data_scientist > analyst > customer)
    role = "analyst"  # Default role if no groups match
    for priority_role in ROLE_PRIORITY:
        if priority_role in mapped_roles:
            role = priority_role
            break  # Found highest priority role
    
    # Log user info for debugging (helps with auth troubleshooting)
    print(f"[AUTH] User: {email}, Role: {role}, Mode: {auth['mode']}")
    
    # Compute effective scope
    effective_scope = {}
    if role == "customer":
        # External customers must be scoped to a health system
        # TODO: Look up from user mapping table in database
        effective_scope["health_system"] = "HFHS"  # Placeholder
    
    return User(
        email=email,
        role=role,
        mode=auth["mode"],
        groups=groups,
        effective_scope=effective_scope
    )

async def get_db_connection(
    auth: dict = Depends(get_auth_token),
) -> AsyncGenerator:
    """Yield a Databricks SQL connection with auto-cleanup."""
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

