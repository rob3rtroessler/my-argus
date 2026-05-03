"""
Connected Accounts Routes

Handles connecting additional Gmail/Calendar accounts:
- GET /api/accounts - List connected accounts
- GET /api/accounts/connect - Start OAuth flow to connect new account
- GET /api/accounts/callback - OAuth callback for connected accounts
- DELETE /api/accounts/:id - Disconnect an account
"""

import os
import logging
from datetime import datetime
from typing import List, Optional

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from backend.services import google_auth
from backend.services import jwt_service
from backend.dependencies import get_db_connection, get_current_user, User
from backend.queries.exec import run_sql

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/accounts", tags=["accounts"])

FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:5173")


# =============================================================================
# MODELS
# =============================================================================

class ConnectedAccount(BaseModel):
    account_id: int
    email: str
    name: Optional[str] = None
    picture: Optional[str] = None
    provider: str
    sync_gmail: bool
    sync_calendar: bool
    last_gmail_sync_at: Optional[str] = None
    last_calendar_sync_at: Optional[str] = None
    created_at: str


# =============================================================================
# ROUTES
# =============================================================================

@router.get("")
async def list_connected_accounts(
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
) -> List[ConnectedAccount]:
    """
    List all connected accounts for the current user.
    """
    if user.user_id == 1 and user.email == "developer@local":
        # Not logged in with real auth
        return []
    
    result = await run_sql(
        conn,
        """
        SELECT account_id, email, name, picture, provider, 
               sync_gmail, sync_calendar, 
               last_gmail_sync_at, last_calendar_sync_at, created_at
        FROM connected_accounts
        WHERE user_id = %(user_id)s
        ORDER BY created_at DESC
        """,
        {"user_id": user.user_id}
    )
    
    return result


@router.get("/connect")
async def connect_account(
    request: Request,
    user: User = Depends(get_current_user),
):
    """
    Start OAuth flow to connect a new Gmail/Calendar account.
    """
    if user.user_id == 1 and user.email == "developer@local":
        raise HTTPException(status_code=401, detail="Must be logged in to connect accounts")
    
    # Build OAuth URL with accounts callback URI
    import urllib.parse
    import secrets
    
    client_id = os.getenv("GOOGLE_CLIENT_ID")
    # Use the accounts callback, not the auth callback
    redirect_uri = "http://localhost:8000/api/accounts/callback"
    
    params = {
        "client_id": client_id,
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "scope": " ".join(google_auth.CONNECT_SCOPES),
        "access_type": "offline",
        "include_granted_scopes": "true",
        "prompt": "select_account consent",  # Force account selection
        "state": f"connect:{user.user_id}",
    }
    
    auth_url = "https://accounts.google.com/o/oauth2/v2/auth?" + urllib.parse.urlencode(params)
    
    logger.info(f"[Accounts] Starting connection flow for user {user.user_id}")
    logger.info(f"[Accounts] Redirect URI: {redirect_uri}")
    return RedirectResponse(url=auth_url)


@router.get("/callback")
async def connect_callback(
    code: str = None,
    state: str = None,
    error: str = None,
    conn = Depends(get_db_connection),
):
    """
    Handle OAuth callback for connecting accounts.
    """
    if error:
        logger.error(f"[Accounts] OAuth error: {error}")
        return RedirectResponse(url=f"{FRONTEND_URL}/accounts?error={error}")
    
    if not code or not state:
        return RedirectResponse(url=f"{FRONTEND_URL}/accounts?error=invalid_request")
    
    # Parse user_id from state
    try:
        _, user_id_str = state.split(":")
        user_id = int(user_id_str)
    except:
        return RedirectResponse(url=f"{FRONTEND_URL}/accounts?error=invalid_state")
    
    try:
        # Exchange code for tokens - MUST use same redirect_uri as in the auth request
        redirect_uri = "http://localhost:8000/api/accounts/callback"
        
        tokens = google_auth.exchange_code_for_tokens(code, redirect_uri=redirect_uri)
        logger.info(f"[Accounts] Got tokens for user {user_id}")
        
        # Get account info
        account_info = google_auth.get_user_info(tokens["access_token"])
        logger.info(f"[Accounts] Connecting account: {account_info['email']}")
        
        # Check if account already connected
        existing = await run_sql(
            conn,
            """
            SELECT account_id FROM connected_accounts 
            WHERE user_id = %(user_id)s AND provider_account_id = %(provider_id)s
            """,
            {"user_id": user_id, "provider_id": account_info["google_id"]}
        )
        
        if existing:
            # Update existing account
            await run_sql(
                conn,
                """
                UPDATE connected_accounts
                SET access_token = %(access_token)s,
                    refresh_token = COALESCE(%(refresh_token)s, refresh_token),
                    token_expires_at = %(expires_at)s,
                    scopes = %(scopes)s::jsonb,
                    updated_at = %(now)s
                WHERE account_id = %(account_id)s
                """,
                {
                    "access_token": tokens["access_token"],
                    "refresh_token": tokens.get("refresh_token"),
                    "expires_at": tokens.get("token_expires_at"),
                    "scopes": str(tokens.get("scopes", [])).replace("'", '"'),
                    "now": datetime.utcnow(),
                    "account_id": existing[0]["account_id"],
                }
            )
            logger.info(f"[Accounts] Updated existing account: {account_info['email']}")
        else:
            # Create new connected account
            await run_sql(
                conn,
                """
                INSERT INTO connected_accounts 
                (user_id, provider, provider_account_id, email, name, picture,
                 access_token, refresh_token, token_expires_at, scopes, created_at, updated_at)
                VALUES 
                (%(user_id)s, 'google', %(provider_id)s, %(email)s, %(name)s, %(picture)s,
                 %(access_token)s, %(refresh_token)s, %(expires_at)s, %(scopes)s::jsonb, %(now)s, %(now)s)
                """,
                {
                    "user_id": user_id,
                    "provider_id": account_info["google_id"],
                    "email": account_info["email"],
                    "name": account_info["name"],
                    "picture": account_info["picture"],
                    "access_token": tokens["access_token"],
                    "refresh_token": tokens.get("refresh_token"),
                    "expires_at": tokens.get("token_expires_at"),
                    "scopes": str(tokens.get("scopes", [])).replace("'", '"'),
                    "now": datetime.utcnow(),
                }
            )
            logger.info(f"[Accounts] Connected new account: {account_info['email']}")
        
        return RedirectResponse(url=f"{FRONTEND_URL}/#/accounts?success=true")
        
    except Exception as e:
        logger.error(f"[Accounts] Connection error: {e}", exc_info=True)
        return RedirectResponse(url=f"{FRONTEND_URL}/#/accounts?error=connection_failed")


@router.delete("/{account_id}")
async def disconnect_account(
    account_id: int,
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Disconnect (remove) a connected account.
    """
    # Verify ownership
    result = await run_sql(
        conn,
        "SELECT account_id FROM connected_accounts WHERE account_id = %(id)s AND user_id = %(user_id)s",
        {"id": account_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Account not found")
    
    await run_sql(
        conn,
        "DELETE FROM connected_accounts WHERE account_id = %(id)s",
        {"id": account_id}
    )
    
    logger.info(f"[Accounts] Disconnected account {account_id} for user {user.user_id}")
    return {"success": True}


# =============================================================================
# EMAIL SYNC ROUTES
# =============================================================================

@router.post("/{account_id}/sync")
async def sync_account_emails(
    account_id: int,
    max_results: int = 100,
    query: Optional[str] = None,
    after_date: Optional[str] = None,
    before_date: Optional[str] = None,
    incremental: bool = True,  # NEW: Auto-use last sync time if no after_date provided
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Sync emails from a connected Gmail account.
    
    Args:
        account_id: Connected account ID
        max_results: Max emails to fetch (default 100, max 50000)
        query: Optional Gmail search query (e.g., "is:unread", "label:INBOX")
        after_date: Fetch emails after this date (YYYY-MM-DD format)
        before_date: Fetch emails before this date (YYYY-MM-DD format)
        incremental: If True and no after_date given, auto-use last_gmail_sync_at (default True)
    """
    from backend.services.gmail_sync import sync_emails_for_account
    
    # Cap max results (50k should be enough for "all")
    max_results = min(max_results, 50000)
    
    # Get account with tokens AND last sync time
    result = await run_sql(
        conn,
        """
        SELECT account_id, user_id, access_token, refresh_token, email, last_gmail_sync_at
        FROM connected_accounts 
        WHERE account_id = %(id)s AND user_id = %(user_id)s
        """,
        {"id": account_id, "user_id": user.user_id}
    )
    
    if not result:
        raise HTTPException(status_code=404, detail="Account not found")
    
    account = result[0]
    
    if not account.get("refresh_token"):
        raise HTTPException(status_code=400, detail="Account missing refresh token - please reconnect")
    
    # Smart incremental sync: use last sync time if no after_date specified
    effective_after_date = after_date
    is_incremental = False
    
    if incremental and not after_date and account.get("last_gmail_sync_at"):
        # Use last sync time, subtract 1 day for safety (overlapping is fine, duplicates are handled)
        last_sync = account["last_gmail_sync_at"]
        if isinstance(last_sync, str):
            from datetime import datetime as dt
            last_sync = dt.fromisoformat(last_sync.replace('Z', '+00:00'))
        from datetime import timedelta
        # Go back 1 day to catch any edge cases
        safe_date = last_sync - timedelta(days=1)
        effective_after_date = safe_date.strftime("%Y-%m-%d")
        is_incremental = True
        logger.info(f"[Accounts] Incremental sync: using after_date={effective_after_date} (last sync was {account['last_gmail_sync_at']})")
    
    logger.info(f"[Accounts] Syncing emails for account {account_id} ({account['email']})")
    logger.info(f"[Accounts] max={max_results}, after={effective_after_date}, before={before_date}, query={query}, incremental={is_incremental}")
    
    stats = await sync_emails_for_account(
        conn=conn,
        account_id=account_id,
        user_id=user.user_id,
        access_token=account.get("access_token"),
        refresh_token=account["refresh_token"],
        max_results=max_results,
        query=query,
        after_date=effective_after_date,
        before_date=before_date,
    )
    
    return {
        "success": True,
        "account_id": account_id,
        "email": account["email"],
        "stats": stats,
        "incremental": is_incremental,
        "sync_range": {
            "after": effective_after_date,
            "before": before_date,
        }
    }


@router.post("/sync-all")
async def sync_all_accounts(
    max_results: int = 100,
    query: Optional[str] = None,
    after_date: Optional[str] = None,
    before_date: Optional[str] = None,
    incremental: bool = True,  # NEW: Auto-use last sync time per account
    user: User = Depends(get_current_user),
    conn = Depends(get_db_connection),
):
    """
    Sync emails from all connected accounts.
    
    Args:
        max_results: Max emails to fetch per account (default 100, max 50000)
        query: Optional Gmail search query
        after_date: Fetch emails after this date (YYYY-MM-DD format)
        before_date: Fetch emails before this date (YYYY-MM-DD format)
        incremental: If True and no after_date given, auto-use last sync time per account
    """
    from backend.services.gmail_sync import sync_emails_for_account
    from datetime import timedelta
    
    # Cap max results (50k should be enough for "all")
    max_results = min(max_results, 50000)
    
    # Get all accounts for user (including last sync time)
    accounts = await run_sql(
        conn,
        """
        SELECT account_id, user_id, access_token, refresh_token, email, last_gmail_sync_at
        FROM connected_accounts 
        WHERE user_id = %(user_id)s AND sync_gmail = true
        """,
        {"user_id": user.user_id}
    )
    
    if not accounts:
        return {"success": True, "message": "No accounts to sync", "results": []}
    
    logger.info(f"[Accounts] Syncing {len(accounts)} accounts, max={max_results}, after={after_date}")
    
    results = []
    total_fetched = 0
    total_new = 0
    
    for account in accounts:
        try:
            # Determine effective after_date for this account
            effective_after_date = after_date
            is_incremental = False
            
            if incremental and not after_date and account.get("last_gmail_sync_at"):
                last_sync = account["last_gmail_sync_at"]
                if isinstance(last_sync, str):
                    from datetime import datetime as dt
                    last_sync = dt.fromisoformat(last_sync.replace('Z', '+00:00'))
                safe_date = last_sync - timedelta(days=1)
                effective_after_date = safe_date.strftime("%Y-%m-%d")
                is_incremental = True
                logger.info(f"[Accounts] Account {account['email']}: incremental from {effective_after_date}")
            
            stats = await sync_emails_for_account(
                conn=conn,
                account_id=account["account_id"],
                user_id=user.user_id,
                access_token=account.get("access_token"),
                refresh_token=account["refresh_token"],
                max_results=max_results,
                query=query,
                after_date=effective_after_date,
                before_date=before_date,
            )
            total_fetched += stats.get("fetched", 0)
            total_new += stats.get("new", 0)
            results.append({
                "account_id": account["account_id"],
                "email": account["email"],
                "success": True,
                "stats": stats,
                "incremental": is_incremental,
            })
        except Exception as e:
            logger.error(f"[Accounts] Failed to sync account {account['account_id']}: {e}")
            results.append({
                "account_id": account["account_id"],
                "email": account["email"],
                "success": False,
                "error": str(e),
            })
    
    return {
        "success": True,
        "results": results,
        "summary": {
            "accounts_synced": len([r for r in results if r["success"]]),
            "total_fetched": total_fetched,
            "total_new": total_new,
        }
    }
