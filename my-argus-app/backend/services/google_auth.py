"""
Google OAuth Service

Handles Google OAuth 2.0 authentication flow for:
1. User sign-in (creates Argus account)
2. Connecting additional Gmail/Calendar accounts
"""

import os
import logging
from typing import Optional, Dict, Any, Tuple
from datetime import datetime, timedelta

from google.oauth2.credentials import Credentials
from google.auth.transport.requests import Request
from google_auth_oauthlib.flow import Flow
from googleapiclient.discovery import build

logger = logging.getLogger(__name__)

# OAuth configuration
GOOGLE_CLIENT_ID = os.getenv("GOOGLE_CLIENT_ID")
GOOGLE_CLIENT_SECRET = os.getenv("GOOGLE_CLIENT_SECRET")
GOOGLE_REDIRECT_URI = os.getenv("GOOGLE_REDIRECT_URI", "http://localhost:8000/api/auth/google/callback")

# Scopes for sign-in only (minimal)
SIGNIN_SCOPES = [
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
]

# Scopes for connecting Gmail/Calendar accounts (extended)
CONNECT_SCOPES = [
    "openid",
    "https://www.googleapis.com/auth/userinfo.email",
    "https://www.googleapis.com/auth/userinfo.profile",
    "https://www.googleapis.com/auth/gmail.readonly",
    "https://www.googleapis.com/auth/gmail.modify",
    "https://www.googleapis.com/auth/drive.readonly",  # Access Google Docs/Drive files
    "https://www.googleapis.com/auth/calendar.readonly",
    "https://www.googleapis.com/auth/calendar.events",
]

# Client config for OAuth flow
def _get_client_config():
    return {
        "web": {
            "client_id": GOOGLE_CLIENT_ID,
            "client_secret": GOOGLE_CLIENT_SECRET,
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "redirect_uris": [GOOGLE_REDIRECT_URI],
        }
    }


def create_auth_url(scopes: list = None, state: str = None, redirect_uri: str = None) -> str:
    """
    Create Google OAuth authorization URL.
    
    Args:
        scopes: OAuth scopes to request (defaults to sign-in scopes)
        state: State parameter to pass through OAuth flow
        redirect_uri: Override default redirect URI
        
    Returns:
        Authorization URL to redirect user to
    """
    # Re-read from env to ensure fresh values (in case module was cached)
    client_id = os.getenv("GOOGLE_CLIENT_ID")
    redir_uri = redirect_uri or os.getenv("GOOGLE_REDIRECT_URI", "http://localhost:8000/api/auth/google/callback")
    
    logger.info(f"[OAuth] Creating auth URL with client_id: {client_id}")
    logger.info(f"[OAuth] Redirect URI: {redir_uri}")
    
    if scopes is None:
        scopes = SIGNIN_SCOPES
    
    # Manual URL construction (bypass library for debugging)
    import urllib.parse
    import secrets
    
    params = {
        "client_id": client_id,
        "redirect_uri": redir_uri,
        "response_type": "code",
        "scope": " ".join(scopes),
        "access_type": "offline",
        "include_granted_scopes": "true",
        "prompt": "consent",
        "state": state or secrets.token_urlsafe(16),
    }
    
    auth_url = "https://accounts.google.com/o/oauth2/v2/auth?" + urllib.parse.urlencode(params)
    logger.info(f"[OAuth] Generated URL: {auth_url}")
    
    return auth_url


def exchange_code_for_tokens(code: str, redirect_uri: str = None, scopes: list = None) -> Dict[str, Any]:
    """
    Exchange authorization code for access and refresh tokens.
    
    Args:
        code: Authorization code from Google callback
        redirect_uri: Must match the one used in auth URL
        scopes: Scopes used in the original request
        
    Returns:
        Dict with tokens and expiry info
    """
    import httpx
    
    # Re-read credentials from env (don't rely on module-level cache)
    client_id = os.getenv("GOOGLE_CLIENT_ID")
    client_secret = os.getenv("GOOGLE_CLIENT_SECRET")
    redir_uri = redirect_uri or os.getenv("GOOGLE_REDIRECT_URI", "http://localhost:8000/api/auth/google/callback")
    
    logger.info(f"[OAuth] Exchanging code for tokens")
    logger.info(f"[OAuth] Client ID: {client_id}")
    logger.info(f"[OAuth] Redirect URI: {redir_uri}")
    
    # Manual token exchange (bypass library issues)
    token_url = "https://oauth2.googleapis.com/token"
    
    data = {
        "code": code,
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uri": redir_uri,
        "grant_type": "authorization_code",
    }
    
    response = httpx.post(token_url, data=data)
    
    if response.status_code != 200:
        logger.error(f"[OAuth] Token exchange failed: {response.status_code} - {response.text}")
        raise Exception(f"Token exchange failed: {response.text}")
    
    token_data = response.json()
    logger.info(f"[OAuth] Token exchange successful")
    
    # Calculate expiry time
    expires_in = token_data.get("expires_in", 3600)
    from datetime import datetime, timedelta
    expires_at = datetime.utcnow() + timedelta(seconds=expires_in)
    
    return {
        "access_token": token_data.get("access_token"),
        "refresh_token": token_data.get("refresh_token"),
        "token_expires_at": expires_at,
        "scopes": token_data.get("scope", "").split() if token_data.get("scope") else [],
    }


def get_user_info(access_token: str) -> Dict[str, Any]:
    """
    Get user profile info from Google.
    
    Args:
        access_token: Valid Google access token
        
    Returns:
        Dict with user info (id, email, name, picture)
    """
    credentials = Credentials(token=access_token)
    
    service = build("oauth2", "v2", credentials=credentials)
    user_info = service.userinfo().get().execute()
    
    return {
        "google_id": user_info.get("id"),
        "email": user_info.get("email"),
        "name": user_info.get("name"),
        "picture": user_info.get("picture"),
    }


def refresh_access_token(refresh_token: str) -> Tuple[str, datetime]:
    """
    Refresh an expired access token.
    
    Args:
        refresh_token: Google refresh token
        
    Returns:
        Tuple of (new_access_token, expires_at)
    """
    credentials = Credentials(
        token=None,
        refresh_token=refresh_token,
        token_uri="https://oauth2.googleapis.com/token",
        client_id=GOOGLE_CLIENT_ID,
        client_secret=GOOGLE_CLIENT_SECRET,
    )
    
    credentials.refresh(Request())
    
    return credentials.token, credentials.expiry


def build_gmail_service(access_token: str = None, refresh_token: str = None):
    """
    Build Gmail API service.
    
    Args:
        access_token: Current access token (optional if refresh_token provided)
        refresh_token: Refresh token for getting new access tokens
        
    Returns:
        Gmail API service instance
    """
    # Re-read from env to ensure fresh values
    client_id = os.getenv("GOOGLE_CLIENT_ID")
    client_secret = os.getenv("GOOGLE_CLIENT_SECRET")
    
    if refresh_token:
        credentials = Credentials(
            token=access_token,
            refresh_token=refresh_token,
            token_uri="https://oauth2.googleapis.com/token",
            client_id=client_id,
            client_secret=client_secret,
        )
        # Auto-refresh if needed
        if not credentials.valid:
            credentials.refresh(Request())
    else:
        credentials = Credentials(token=access_token)
    
    return build("gmail", "v1", credentials=credentials)


def build_calendar_service(access_token: str = None, refresh_token: str = None):
    """
    Build Google Calendar API service.
    
    Args:
        access_token: Current access token (optional if refresh_token provided)
        refresh_token: Refresh token for getting new access tokens
        
    Returns:
        Calendar API service instance
    """
    if refresh_token:
        credentials = Credentials(
            token=access_token,
            refresh_token=refresh_token,
            token_uri="https://oauth2.googleapis.com/token",
            client_id=GOOGLE_CLIENT_ID,
            client_secret=GOOGLE_CLIENT_SECRET,
        )
        if not credentials.valid:
            credentials.refresh(Request())
    else:
        credentials = Credentials(token=access_token)
    
    return build("calendar", "v3", credentials=credentials)


def build_drive_service(access_token: str = None, refresh_token: str = None):
    """
    Build Google Drive API service.
    
    Args:
        access_token: Current access token (optional if refresh_token provided)
        refresh_token: Refresh token for getting new access tokens
        
    Returns:
        Drive API service instance
    """
    # Re-read from env to ensure fresh values
    client_id = os.getenv("GOOGLE_CLIENT_ID")
    client_secret = os.getenv("GOOGLE_CLIENT_SECRET")
    
    if refresh_token:
        credentials = Credentials(
            token=access_token,
            refresh_token=refresh_token,
            token_uri="https://oauth2.googleapis.com/token",
            client_id=client_id,
            client_secret=client_secret,
        )
        if not credentials.valid:
            credentials.refresh(Request())
    else:
        credentials = Credentials(token=access_token)
    
    return build("drive", "v3", credentials=credentials)
