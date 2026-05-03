"""
JWT Service

Handles JWT token creation and validation for user sessions.
"""

import os
import logging
from datetime import datetime, timedelta
from typing import Optional, Dict, Any

from jose import jwt, JWTError

logger = logging.getLogger(__name__)

# JWT configuration from environment
JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-production")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")
JWT_EXPIRY_DAYS = int(os.getenv("JWT_EXPIRY_DAYS", "30"))

# Cookie settings
COOKIE_NAME = "argus_auth"
COOKIE_MAX_AGE = 60 * 60 * 24 * JWT_EXPIRY_DAYS  # seconds


def create_access_token(user_id: int, email: str, name: str = None) -> str:
    """
    Create a JWT access token for a user.
    
    Args:
        user_id: Database user ID
        email: User's email address
        name: User's display name
        
    Returns:
        Encoded JWT token string
    """
    expire = datetime.utcnow() + timedelta(days=JWT_EXPIRY_DAYS)
    
    payload = {
        "sub": str(user_id),
        "email": email,
        "name": name,
        "exp": expire,
        "iat": datetime.utcnow(),
    }
    
    token = jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)
    logger.info(f"[JWT] Created token for user {user_id} ({email}), expires {expire}")
    
    return token


def decode_access_token(token: str) -> Optional[Dict[str, Any]]:
    """
    Decode and validate a JWT token.
    
    Args:
        token: JWT token string
        
    Returns:
        Decoded payload dict or None if invalid/expired
    """
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
        return payload
    except JWTError as e:
        logger.warning(f"[JWT] Token validation failed: {e}")
        return None


def get_user_from_token(token: str) -> Optional[Dict[str, Any]]:
    """
    Extract user info from a valid JWT token.
    
    Args:
        token: JWT token string
        
    Returns:
        Dict with user_id, email, name or None if invalid
    """
    payload = decode_access_token(token)
    if not payload:
        return None
    
    return {
        "user_id": int(payload.get("sub")),
        "email": payload.get("email"),
        "name": payload.get("name"),
    }
