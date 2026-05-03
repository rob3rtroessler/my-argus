"""
my-argus-app FastAPI Application

A personal operating system for life.

Architecture:
- Routes: backend/routes/
- Services: backend/services/
- Queries: backend/queries/
- Models: backend/models/
"""

# Suppress noisy warnings
import warnings
import logging

# Suppress urllib3 LibreSSL warning (macOS uses LibreSSL instead of OpenSSL)
warnings.filterwarnings("ignore", message="urllib3 v2 only supports OpenSSL")

# Suppress databricks pyarrow warning
logging.getLogger("databricks.sql").setLevel(logging.ERROR)

from pathlib import Path
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from starlette.middleware.gzip import GZipMiddleware
from dotenv import load_dotenv

from backend.routes.core import router as core_router
from backend.routes.decisions import router as decisions_router
from backend.routes.tasks import router as tasks_router
from backend.routes.spheres import router as spheres_router
from backend.routes.argus import router as argus_router
from backend.routes.events import router as events_router
from backend.routes.auth import router as auth_router
from backend.routes.accounts import router as accounts_router
from backend.routes.messages import router as messages_router
from backend.routes.rules import router as rules_router
from backend.routes.documents import router as documents_router
from backend.routes.context import router as context_router
from backend.middleware import add_middleware
from backend.exceptions import register_exception_handlers


# -------------------------------------------------------------------
# LOCAL DEV MODE: load .env (ignored in Databricks Apps runtime)
# -------------------------------------------------------------------
try:
    load_dotenv()
except:
    pass


# -------------------------------------------------------------------
# Create FastAPI app
# -------------------------------------------------------------------
app = FastAPI(
    title="my-argus-app",
    description="Personal Operating System for Life",
    version="1.0.0"
)

# Compress large responses
app.add_middleware(GZipMiddleware, minimum_size=1024)

# Add custom middleware (request ID, timing)
add_middleware(app)

# Register custom exception handlers
register_exception_handlers(app)

# Include routers
app.include_router(auth_router)  # Auth first (login/logout)
app.include_router(accounts_router)  # Connected accounts
app.include_router(messages_router)  # Synced emails
app.include_router(documents_router)  # Linked Google Docs
app.include_router(core_router)
app.include_router(decisions_router)
app.include_router(tasks_router)
app.include_router(events_router)
app.include_router(spheres_router)
app.include_router(rules_router)  # Classification rules
app.include_router(context_router)  # User context (values, principles, etc.)
app.include_router(argus_router)


# -------------------------------------------------------------------
# STATIC FILES & FRONTEND SERVING
# -------------------------------------------------------------------

# Path to the React build (standard Vite output: frontend/dist)
FRONTEND_DIR = Path(__file__).parent / "frontend" / "dist"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"
FRONTEND_ASSETS = FRONTEND_DIR / "assets"

# Only mount frontend if build exists (allows API-only mode during dev)
if FRONTEND_INDEX.exists():
    # Mount the frontend assets (JS, CSS, images)
    app.mount("/assets", StaticFiles(directory=FRONTEND_ASSETS), name="frontend-assets")
    
    # Serve the frontend index.html for the root path
    @app.get("/")
    async def serve_frontend():
        return FileResponse(FRONTEND_INDEX)
    
    # Catch-all: serve frontend for any non-API route (SPA client-side routing)
    @app.get("/{full_path:path}")
    async def serve_spa_fallback(full_path: str):
        # API routes should be handled by routers above
        if full_path.startswith("api/"):
            from fastapi.responses import JSONResponse
            return JSONResponse({"error": "Not found"}, status_code=404)
        return FileResponse(FRONTEND_INDEX)
else:
    # No frontend build - show helpful message
    @app.get("/")
    async def no_frontend():
        return {
            "message": "my-argus-app API is running",
            "frontend": "Not built yet. Run: cd frontend && npm install && npm run build",
            "docs": "/docs"
        }


# -------------------------------------------------------------------
# LOCAL DEV MODE — run with: python app.py
# -------------------------------------------------------------------
if __name__ == "__main__":
    import uvicorn
    import os
    uvicorn.run(
        "app:app",
        host=os.getenv("UVICORN_HOST", "127.0.0.1"),
        port=int(os.getenv("UVICORN_PORT", "8000")),
        reload=True,
    )
