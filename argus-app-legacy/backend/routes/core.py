# argus-app/backend/routes/core.py
"""
Core routes: index, user info, and debug endpoints.
"""
import os
from typing import Optional
import httpx
from fastapi import APIRouter, Depends, Request
from fastapi.responses import FileResponse, JSONResponse

from databricks.sdk import WorkspaceClient
from databricks.sdk.core import Config

from backend.dependencies import get_current_user, get_auth_token, User
from backend.rbac import requires_role


router = APIRouter(tags=["core"])


# Note: The root "/" route is handled in app.py (serves React frontend)


@router.get("/api/me")
@requires_role()  # Allow everyone (any authenticated user)
async def me(
    request: Request,
    auth: dict = Depends(get_auth_token),
    user: User = Depends(get_current_user),  # For RBAC
):
    """
    Returns the current user info.
    
    - App mode: Uses OBO token to call Databricks SCIM API
    - Local mode: Uses PAT with WorkspaceClient
    """
    host = os.getenv("DATABRICKS_HOST") or os.getenv("DATABRICKS_WORKSPACE_URL") or ""
    if not host.startswith(("http://", "https://")):
        host = "https://" + host
    
    # App mode: Call Databricks API with OBO token
    if auth["mode"] == "app":
        async def get_json(path: str) -> Optional[dict]:
            """Helper to call Databricks REST API."""
            url = f"{host.rstrip('/')}{path}"
            headers = {"Authorization": f"Bearer {auth['token']}"}
            async with httpx.AsyncClient(timeout=15) as client:
                resp = await client.get(url, headers=headers)
                try:
                    return resp.json()
                except:
                    return {"status": resp.status_code, "text": resp.text}
        
        # Try SCIM v2 endpoint first, fallback to IAM endpoint
        me_data = await get_json("/api/2.0/preview/scim/v2/Me") \
               or await get_json("/api/2.0/preview/iam/current-user")
        
        return {"mode": "app", "current_user": me_data}
    
    # Local mode: Use WorkspaceClient with PAT
    if not auth["token"]:
        return JSONResponse(
            {"error": "No local PAT set (DATABRICKS_TOKEN)."},
            status_code=401
        )
    
    w = WorkspaceClient(config=Config(host=host, token=auth["token"]))
    me_data = w.current_user.me()
    return {"mode": "local", "current_user": me_data.as_dict()}


@router.get("/api/debug/env")
@requires_role()  # Allow everyone (any authenticated user)
async def debug_env(
    request: Request,
    auth: dict = Depends(get_auth_token),
    user: User = Depends(get_current_user),  # For RBAC
):
    """
    Debug endpoint to check environment configuration.
    Shows only the 3 things the SQL connector needs.
    """
    host = os.getenv("DATABRICKS_HOST") or os.getenv("DATABRICKS_WORKSPACE_URL")
    http_path = os.getenv("DATABRICKS_SQL_HTTP_PATH") or os.getenv("DATABRICKS_HTTP_PATH")
    obo = request.headers.get("X-Forwarded-Access-Token")
    
    return {
        "mode": auth["mode"],
        "host": host,
        "http_path": http_path,
        "obo_token_present": bool(obo),
        "obo_token_len": len(obo or ""),
        "has_local_token": bool(auth.get("token")),
        "x_forwarded_headers": {
            "user": request.headers.get("X-Forwarded-User"),
            "email": request.headers.get("X-Forwarded-Email"),
            "scopes_hint": request.headers.get("X-Forwarded-Scopes") or None,
        },
    }

