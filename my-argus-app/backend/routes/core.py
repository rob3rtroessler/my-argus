# my-argus-app/backend/routes/core.py
"""
Core routes: health checks and user info.
"""
from datetime import datetime
from fastapi import APIRouter, Depends
from backend.dependencies import get_auth_token, get_current_user, get_db_connection, User
from backend.queries.exec import run_sql

router = APIRouter(tags=["core"])


@router.get("/api/health")
async def health():
    """
    Basic health check - no auth required.
    Use this for load balancer health checks.
    """
    return {
        "status": "ok",
        "app": "my-argus-app",
        "version": "1.0.0",
        "timestamp": datetime.utcnow().isoformat()
    }


@router.get("/api/health/db")
async def health_db(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Database connectivity check.
    Returns connection status and server timestamp.
    """
    try:
        result = await run_sql(conn, "SELECT 1 as ok, current_timestamp() as ts", timeout_sec=10)
        return {
            "status": "ok",
            "database": "connected",
            "mode": auth["mode"],
            "server_time": result[0]["ts"] if result else None
        }
    except Exception as e:
        return {
            "status": "error",
            "database": "disconnected",
            "error": str(e)
        }


@router.get("/api/me")
async def me(user: User = Depends(get_current_user)):
    """
    Return current user info.
    """
    return {
        "email": user.email,
        "mode": user.mode,
        "authenticated": True
    }
