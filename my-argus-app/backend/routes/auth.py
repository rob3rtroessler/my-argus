"""
Authentication Routes

Handles Google OAuth sign-in flow:
- GET /api/auth/google/login - Redirects to Google OAuth
- GET /api/auth/google/callback - Handles OAuth callback, creates user, sets JWT cookie
- GET /api/auth/me - Returns current authenticated user
- POST /api/auth/logout - Clears auth cookie
"""

import os
import logging
from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Response, Request
from fastapi.responses import RedirectResponse

from backend.services import google_auth
from backend.services import jwt_service
from backend.dependencies import get_db_connection
from backend.queries.exec import run_sql, run_sql_returning

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/auth", tags=["auth"])

FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:5173")


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

async def get_or_create_user(conn, google_id: str, email: str, name: str, picture: str) -> dict:
    """
    Find existing user by Google ID or email, or create new user.
    
    Returns user record dict.
    """
    # First, try to find by Google ID
    result = await run_sql(
        conn,
        "SELECT * FROM users WHERE google_id = %(google_id)s",
        {"google_id": google_id}
    )
    
    if result:
        user = result[0]
        # Update last login and picture
        await run_sql(
            conn,
            """
            UPDATE users 
            SET last_login_at = %(now)s, display_name = %(name)s, picture = %(picture)s
            WHERE user_id = %(user_id)s
            """,
            {"now": datetime.utcnow(), "name": name, "picture": picture, "user_id": user["user_id"]}
        )
        logger.info(f"[Auth] Existing user logged in: {email} (ID: {user['user_id']})")
        # Add email/name for JWT (using primary_email column)
        user["email"] = user.get("primary_email")
        user["name"] = user.get("display_name") or name
        return user
    
    # Try to find by email (might be a legacy user without google_id)
    result = await run_sql(
        conn,
        "SELECT * FROM users WHERE primary_email = %(email)s",
        {"email": email}
    )
    
    if result:
        user = result[0]
        # Link Google account to existing user
        await run_sql(
            conn,
            """
            UPDATE users 
            SET google_id = %(google_id)s, picture = %(picture)s, auth_provider = 'google', 
                last_login_at = %(now)s, display_name = %(name)s
            WHERE user_id = %(user_id)s
            """,
            {"google_id": google_id, "picture": picture, "now": datetime.utcnow(), 
             "name": name, "user_id": user["user_id"]}
        )
        logger.info(f"[Auth] Linked Google to existing user: {email} (ID: {user['user_id']})")
        user["email"] = user.get("primary_email")
        user["name"] = user.get("display_name") or name
        return user
    
    # Create new user
    # Generate a username from email (before @)
    username = email.split("@")[0].replace(".", "_").lower()
    
    result = await run_sql(
        conn,
        """
        INSERT INTO users (username, primary_email, display_name, google_id, picture, auth_provider, last_login_at, created_at)
        VALUES (%(username)s, %(email)s, %(name)s, %(google_id)s, %(picture)s, 'google', %(now)s, %(now)s)
        RETURNING *
        """,
        {"username": username, "email": email, "name": name, "google_id": google_id, "picture": picture, "now": datetime.utcnow()}
    )
    
    user = result[0] if result else None
    if user:
        logger.info(f"[Auth] Created new user: {email} (ID: {user['user_id']})")
        user["email"] = email
        user["name"] = name
    return user


# =============================================================================
# AUTH ROUTES
# =============================================================================

@router.get("/google/login")
async def google_login():
    """
    Initiate Google OAuth flow.
    Redirects user to Google's consent screen.
    """
    auth_url = google_auth.create_auth_url(
        scopes=google_auth.SIGNIN_SCOPES,
        state="login",
    )
    logger.info("[Auth] Redirecting to Google OAuth")
    return RedirectResponse(url=auth_url)


@router.get("/google/callback")
async def google_callback(
    code: str = None,
    state: str = None,
    error: str = None,
    conn = Depends(get_db_connection),
):
    """
    Handle Google OAuth callback.
    
    1. Exchange code for tokens
    2. Get user info from Google
    3. Create or update user in DB
    4. Generate JWT and set cookie
    5. Redirect to frontend
    """
    if error:
        logger.error(f"[Auth] OAuth error: {error}")
        return RedirectResponse(url=f"{FRONTEND_URL}/login?error={error}")
    
    if not code:
        logger.error("[Auth] No authorization code received")
        return RedirectResponse(url=f"{FRONTEND_URL}/login?error=no_code")
    
    try:
        # Exchange code for tokens
        tokens = google_auth.exchange_code_for_tokens(code)
        logger.info("[Auth] Exchanged code for tokens")
        
        # Get user info
        user_info = google_auth.get_user_info(tokens["access_token"])
        logger.info(f"[Auth] Got user info: {user_info['email']}")
        
        # Get or create user in database
        user = await get_or_create_user(
            conn,
            google_id=user_info["google_id"],
            email=user_info["email"],
            name=user_info["name"],
            picture=user_info["picture"],
        )
        
        # Create JWT
        jwt_token = jwt_service.create_access_token(
            user_id=user["user_id"],
            email=user["email"],
            name=user["name"],
        )
        
        # Create redirect response with cookie
        response = RedirectResponse(url=FRONTEND_URL, status_code=302)
        response.set_cookie(
            key=jwt_service.COOKIE_NAME,
            value=jwt_token,
            max_age=jwt_service.COOKIE_MAX_AGE,
            httponly=True,
            samesite="lax",
            secure=False,  # Set to True in production with HTTPS
        )
        
        logger.info(f"[Auth] Login successful for {user['email']}, redirecting to frontend")
        return response
        
    except Exception as e:
        logger.error(f"[Auth] OAuth callback error: {e}", exc_info=True)
        return RedirectResponse(url=f"{FRONTEND_URL}/login?error=auth_failed")


@router.get("/me")
async def get_current_user_route(
    request: Request,
    conn = Depends(get_db_connection),
):
    """
    Get the currently authenticated user.
    
    Returns user info if authenticated, 401 if not.
    """
    # Get token from cookie
    token = request.cookies.get(jwt_service.COOKIE_NAME)
    
    if not token:
        raise HTTPException(status_code=401, detail="Not authenticated")
    
    # Decode and validate token
    user_info = jwt_service.get_user_from_token(token)
    
    if not user_info:
        raise HTTPException(status_code=401, detail="Invalid or expired token")
    
    # Get fresh user data from database
    result = await run_sql(
        conn,
        "SELECT user_id, primary_email, display_name, picture, created_at, last_login_at FROM users WHERE user_id = %(user_id)s",
        {"user_id": user_info["user_id"]}
    )
    
    if not result:
        raise HTTPException(status_code=401, detail="User not found")
    
    user = result[0]
    return {
        "user_id": user["user_id"],
        "email": user["primary_email"],
        "name": user["display_name"],
        "picture": user["picture"],
        "created_at": user["created_at"] if isinstance(user["created_at"], str) else (user["created_at"].isoformat() if user["created_at"] else None),
        "last_login_at": user["last_login_at"] if isinstance(user["last_login_at"], str) else (user["last_login_at"].isoformat() if user["last_login_at"] else None),
    }


@router.post("/logout")
async def logout(response: Response):
    """
    Log out the current user by clearing the auth cookie.
    """
    response = Response(content='{"success": true}', media_type="application/json")
    response.delete_cookie(
        key=jwt_service.COOKIE_NAME,
        httponly=True,
        samesite="lax",
    )
    logger.info("[Auth] User logged out")
    return response
