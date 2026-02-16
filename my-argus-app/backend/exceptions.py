# my-argus-app/backend/exceptions.py
"""Custom exceptions and global exception handlers."""
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse


class DatabaseError(Exception):
    """Raised when a database query fails."""
    def __init__(self, message: str, context: dict = None):
        self.message = message
        self.context = context or {}


def register_exception_handlers(app: FastAPI):
    """Register global exception handlers for consistent error responses."""
    
    @app.exception_handler(DatabaseError)
    async def database_error_handler(req: Request, exc: DatabaseError):
        rid = req.headers.get("X-Request-ID", "unknown")
        return JSONResponse(
            status_code=500,
            content={
                "error": "Database query failed",
                "details": exc.message,
                "context": {"route": str(req.url.path), **exc.context},
                "request_id": rid,
            },
        )
    
    @app.exception_handler(Exception)
    async def generic_error_handler(req: Request, exc: Exception):
        """Catch-all for unhandled exceptions."""
        rid = req.headers.get("X-Request-ID", "unknown")
        return JSONResponse(
            status_code=500,
            content={
                "error": "Internal server error",
                "details": str(exc),
                "request_id": rid,
            }
        )
