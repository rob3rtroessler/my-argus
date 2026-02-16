"""
Argus FastAPI Application

Clean, layered architecture:
- Routes: backend/routes/
- Services: backend/services/
- Queries: backend/queries/
- Models: backend/models/
"""

import os
from pathlib import Path
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from starlette.middleware.gzip import GZipMiddleware
from dotenv import load_dotenv

from backend.routes.core import router as core_router
from backend.routes.em_analytics import router as em_analytics_router
from backend.routes.coding_quality import router as coding_quality_router
from backend.routes.feedback_loop import router as feedback_loop_router
from backend.routes.quality_report import router as quality_report_router
from backend.routes.curator import router as curator_router
from backend.routes.customer_validation import router as customer_validation_router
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
    title="CMX Argus",
    version="2.0.0"
)

# Compress large responses
app.add_middleware(GZipMiddleware, minimum_size=1024)

# Add custom middleware (request ID, timing)
add_middleware(app)

# Register custom exception handlers
register_exception_handlers(app)

# Include routers
app.include_router(core_router)            
app.include_router(em_analytics_router)
app.include_router(coding_quality_router) 
app.include_router(feedback_loop_router)
app.include_router(quality_report_router)
app.include_router(curator_router) 
app.include_router(customer_validation_router) 


# -------------------------------------------------------------------
# STATIC FILES & FRONTEND SERVING
# -------------------------------------------------------------------

# Path to the React build (standard Vite output: frontend/dist)
FRONTEND_DIR = Path(__file__).parent / "frontend" / "dist"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"
FRONTEND_ASSETS = FRONTEND_DIR / "assets"

# Check if React build exists
if not FRONTEND_INDEX.exists():
    raise RuntimeError(
        "\n\n"
        "❌ Frontend build not found!\n"
        "   Missing: frontend/dist/index.html\n\n"
        "   To build, run:\n"
        "     cd frontend && npm install && npm run build\n\n"
        "   Then commit frontend/dist/ and redeploy.\n"
    )

# Mount the frontend assets (JS, CSS, images)
app.mount("/assets", StaticFiles(directory=FRONTEND_ASSETS), name="frontend-assets")

# Serve shared static assets (brand logos, etc.)
app.mount("/static/assets", StaticFiles(directory="static/assets"), name="shared-assets")

# Serve the frontend index.html for the root path
@app.get("/")
async def serve_frontend():
    return FileResponse(FRONTEND_INDEX)

# Catch-all: serve frontend for any non-API route (SPA client-side routing)
# Note: This only handles paths that don't match any router above
@app.get("/{full_path:path}")
async def serve_spa_fallback(full_path: str):
    # API routes should be handled by routers above - if we get here, it's a 404
    # (But normally we won't reach this for /api/* since routers take priority)
    if full_path.startswith("api/"):
        from fastapi.responses import JSONResponse
        return JSONResponse({"error": "Not found"}, status_code=404)
    return FileResponse(FRONTEND_INDEX)


# -------------------------------------------------------------------
# LOCAL DEV MODE — ignored in Databricks Apps runtime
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
