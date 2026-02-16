# my-argus-app/backend/middleware.py
"""Request middleware for logging and timing."""
import time
from uuid import uuid4
from fastapi import FastAPI, Request


def add_middleware(app: FastAPI):
    """Add request ID and timing middleware to the FastAPI app."""
    
    @app.middleware("http")
    async def request_id_and_timing(request: Request, call_next):
        # Generate or use existing request ID
        rid = request.headers.get("X-Request-ID") or uuid4().hex[:8]
        start = time.perf_counter()
        
        # Process request
        response = await call_next(request)
        
        # Add timing and request ID to response
        ms = (time.perf_counter() - start) * 1000
        response.headers["X-Request-ID"] = rid
        response.headers["X-Process-Time-Ms"] = f"{ms:.1f}"
        
        # Simple structured log
        print(f"[{rid}] {request.method} {request.url.path} {response.status_code} {ms:.1f}ms")
        
        return response
