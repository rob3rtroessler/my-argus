# my-argus-app/backend/dependencies.py
"""
FastAPI dependencies for authentication and database connections.

PostgreSQL version - simplified for personal use.
"""
import os
import contextlib
from typing import AsyncGenerator, Generator, Optional, List, Dict, Any
from fastapi import Depends, HTTPException, Request
from pydantic import BaseModel
import psycopg2
from psycopg2.extras import RealDictCursor

from .config import settings


class User(BaseModel):
    """Current user info."""
    user_id: int = 1  # Default user for single-user mode
    email: str = "developer@local"
    username: str = "developer"
    name: Optional[str] = None
    picture: Optional[str] = None


async def get_current_user(req: Request) -> User:
    """
    Get current user info from JWT cookie or fall back to default user.
    
    This supports both:
    1. Real Google OAuth users (JWT cookie present)
    2. Development mode (no auth, uses default user)
    """
    from backend.services import jwt_service
    
    # Try to get JWT from cookie
    token = req.cookies.get(jwt_service.COOKIE_NAME)
    
    if token:
        # Validate JWT and get user info
        user_info = jwt_service.get_user_from_token(token)
        if user_info:
            return User(
                user_id=user_info["user_id"],
                email=user_info["email"],
                username=user_info["email"].split("@")[0],
                name=user_info.get("name"),
            )
    
    # Fall back to default user for development
    # This allows the app to work without being logged in during dev
    return User()


def get_db_connection() -> Generator:
    """
    Yield a PostgreSQL connection with auto-cleanup.
    
    Connection is created per-request and closed after response.
    Uses RealDictCursor to return rows as dictionaries.
    """
    conn = psycopg2.connect(
        host=settings.db_host,
        port=settings.db_port,
        dbname=settings.db_name,
        user=settings.db_user,
        password=settings.db_password,
        cursor_factory=RealDictCursor
    )
    try:
        yield conn
    finally:
        with contextlib.suppress(Exception):
            conn.close()


# Alias for FastAPI dependency injection
get_db = get_db_connection


class Database:
    """
    Database helper class for executing queries.
    
    Wraps psycopg2 connection with convenient methods.
    """
    
    def __init__(self, conn):
        self.conn = conn
    
    def execute(self, query: str, params: tuple = None) -> None:
        """Execute a query without returning results."""
        with self.conn.cursor() as cur:
            cur.execute(query, params)
        self.conn.commit()
    
    def fetch_one(self, query: str, params: tuple = None) -> Optional[Dict[str, Any]]:
        """Execute a query and return one row as dict."""
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            row = cur.fetchone()
            return dict(row) if row else None
    
    def fetch_all(self, query: str, params: tuple = None) -> List[Dict[str, Any]]:
        """Execute a query and return all rows as list of dicts."""
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()
            return [dict(row) for row in rows]
    
    def insert_returning(self, query: str, params: tuple = None) -> Optional[Dict[str, Any]]:
        """Execute an INSERT with RETURNING and return the row."""
        with self.conn.cursor() as cur:
            cur.execute(query, params)
            row = cur.fetchone()
            self.conn.commit()
            return dict(row) if row else None
    
    def commit(self):
        """Commit the current transaction."""
        self.conn.commit()
    
    def rollback(self):
        """Rollback the current transaction."""
        self.conn.rollback()


def get_database(conn = Depends(get_db_connection)) -> Database:
    """
    Get a Database helper instance.
    
    Usage in routes:
        @router.get("/items")
        def list_items(db: Database = Depends(get_database)):
            return db.fetch_all("SELECT * FROM items")
    """
    return Database(conn)
