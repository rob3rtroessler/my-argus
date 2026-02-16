# Phase 1: Core Shell

**Goal**: Create a new `my-argus-app/` folder with a clean, rebranded shell by copying only the reusable infrastructure from `argus-app-legacy/`.

---

## 1.1 Create my-argus-app Folder Structure

```bash
# From workspace root (/Users/rob3rtroessler/Documents/my-argus)
mkdir my-argus-app
cd my-argus-app

# Initialize structure
mkdir -p backend/{models,routes,services,queries,utils}
mkdir -p frontend/src/{components/layout,layouts,modules,pages,services,constants}
mkdir -p sql/schema
mkdir -p static/assets/brand
```

---

## 1.2 Copy Core Backend Files

### Files to copy from `argus-app-legacy/backend/` → `my-argus-app/backend/`:

| Source | Destination | Modifications |
|--------|-------------|---------------|
| `__init__.py` | `backend/__init__.py` | None |
| `config.py` | `backend/config.py` | Remove work-specific settings |
| `dependencies.py` | `backend/dependencies.py` | Simplify role mapping for personal use |
| `exceptions.py` | `backend/exceptions.py` | None |
| `middleware.py` | `backend/middleware.py` | None |
| `utils/json.py` | `backend/utils/json.py` | None |
| `queries/exec.py` | `backend/queries/exec.py` | None |

### `backend/dependencies.py` modifications:

```python
# Simplified for single-user personal app
class User(BaseModel):
    email: str
    mode: str  # "app" | "local"

# Remove ROLE_MAPPING and RBAC complexity for now
# Can add back when multi-user features are needed
```

### `backend/routes/core.py` — Simplified:

```python
"""Core routes: health check and user info."""
import os
from fastapi import APIRouter, Depends, Request
from backend.dependencies import get_auth_token, get_db_connection

router = APIRouter(tags=["core"])

@router.get("/api/health")
async def health():
    """Basic health check."""
    return {"status": "ok", "app": "my-argus-app"}

@router.get("/api/health/db")
async def health_db(conn=Depends(get_db_connection)):
    """Health check with database connectivity test."""
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.fetchone()
        return {"status": "ok", "database": "connected"}
    except Exception as e:
        return {"status": "error", "database": str(e)}

@router.get("/api/me")
async def me(auth: dict = Depends(get_auth_token)):
    """Return current user info."""
    return {"mode": auth["mode"], "authenticated": True}
```

---

## 1.3 Copy Core Frontend Files

### Files to copy from `argus-app-legacy/frontend/src/` → `my-argus-app/frontend/src/`:

| Source | Destination | Modifications |
|--------|-------------|---------------|
| `main.jsx` | `frontend/src/main.jsx` | Update routes |
| `App.jsx` | `frontend/src/App.jsx` | Remove module routes |
| `services/api.js` | `frontend/src/services/api.js` | None |
| `components/layout/TileWrapper.jsx` | Same path | Remove CaseFilterContext dependency |
| `components/layout/GridContainer.jsx` | Same path | None |
| `components/layout/InTileInfoView.jsx` | Same path | None |
| `layouts/DashboardLayout.jsx` | Same path | Rebrand, simplify tabs |

### `frontend/src/App.jsx` — Clean version:

```jsx
import React from 'react';
import { BrowserRouter, Routes, Route } from 'react-router-dom';
import DashboardLayout from './layouts/DashboardLayout';
import HomePage from './pages/HomePage';

function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<DashboardLayout />}>
          <Route index element={<HomePage />} />
          {/* Add new modules here */}
        </Route>
      </Routes>
    </BrowserRouter>
  );
}

export default App;
```

### `frontend/src/layouts/DashboardLayout.jsx` — Rebranded for my-argus-app:

```jsx
import React, { useState } from 'react';
import { Outlet, Link, useLocation } from 'react-router-dom';

const DashboardLayout = () => {
  const location = useLocation();
  const [isEditMode, setIsEditMode] = useState(false);
  const [showAddTileModal, setShowAddTileModal] = useState(false);

  const contextValue = { 
    isEditMode, 
    showAddTileModal, 
    setShowAddTileModal 
  };

  return (
    <div className="d-flex flex-column min-vh-100">
      {/* Topbar */}
      <div className="topbar">
        
        {/* Brand */}
        <Link to="/" className="brand">
          <i className="bi bi-eye-fill" style={{ fontSize: '20px', color: 'var(--argus-purple)' }}></i>
          MY-ARGUS
        </Link>

        {/* Tabs - Will be populated as modules are built */}
        <div className="tabs">
          <Link 
            to="/" 
            className={`tab ${location.pathname === '/' ? 'active' : ''}`}
          >
            Home
          </Link>
          {/* Future: Calendar, Buckets, Goals, Decisions */}
        </div>

        {/* User & Actions */}
        <div className="user-section">
          {!isEditMode ? (
            <button 
              className="user-button"
              onClick={() => setIsEditMode(true)}
            >
              <i className="bi bi-pencil-square"></i>
              <span style={{ marginLeft: '6px' }}>Customize</span>
            </button>
          ) : (
            <div className="btn-group" role="group">
              <button className="user-button edit-mode-btn active" disabled>
                <i className="bi bi-pencil-square"></i>
              </button>
              <button 
                className="user-button edit-mode-btn active"
                onClick={() => setShowAddTileModal(true)}
              >
                <i className="bi bi-plus-lg"></i>
              </button>
              <button 
                className="user-button edit-mode-btn active"
                onClick={() => setIsEditMode(false)}
              >
                <i className="bi bi-check-lg"></i> Done
              </button>
            </div>
          )}

          <div className="user-button">
            <div className="user-avatar">
              <i className="bi bi-person-fill"></i>
            </div>
            <i className="bi bi-chevron-down small opacity-50"></i>
          </div>
        </div>
      </div>

      <main className="flex-grow-1 bg-light">
        <Outlet context={contextValue} />
      </main>
    </div>
  );
};

export default DashboardLayout;
```

### `frontend/src/pages/HomePage.jsx` — Placeholder:

```jsx
import React from 'react';
import { useOutletContext } from 'react-router-dom';

const HomePage = () => {
  const { isEditMode } = useOutletContext();

  return (
    <div className="p-4">
      <div className="text-center py-5">
        <i className="bi bi-eye-fill" style={{ fontSize: '48px', color: 'var(--argus-purple)' }}></i>
        <h1 className="mt-3">Welcome to My Argus</h1>
        <p className="text-muted">Your personal operating system for life</p>
        <p className="text-muted small">
          {isEditMode ? 'Edit mode is ON' : 'Click Customize to edit your dashboard'}
        </p>
      </div>
    </div>
  );
};

export default HomePage;
```

### `frontend/src/components/layout/TileWrapper.jsx` — Decoupled:

Remove the `CaseFilterContext` dependency by making it generic:

```jsx
// Key changes:
// 1. Remove: import CaseFilterContext from '@/modules/coding-quality/context/CaseFilterContext';
// 2. Remove: useTileRegistration() hook
// 3. Remove: hasContext checks
// 4. Make InTileConnectionView optional (pass as prop if needed)

// The tile becomes a pure presentational wrapper that any module can use
```

---

## 1.4 Trim CSS to Core Only

### `frontend/src/index.css` — Keep only these sections:

```css
/* ==========================================================================
   MY-ARGUS CORE STYLES
   Keep: Sections 1-3 from legacy (Design Tokens, Topbar, Grid/Tile System)
   Remove: Sections 4-8 (Data Flow Badge, Modals, Tile Bars, Curator, Charts)
   ========================================================================== */

@import 'bootstrap/dist/css/bootstrap.min.css';
@import url('https://cdn.jsdelivr.net/npm/bootstrap-icons@1.11.3/font/bootstrap-icons.min.css');
@import '/node_modules/react-grid-layout/css/styles.css';
@import '/node_modules/react-resizable/css/styles.css';

/* ==========================================================================
   1. DESIGN TOKENS & GLOBALS
   ========================================================================== */
:root {
  /* Brand Colors - Rebrand from CMX to Argus */
  --argus-purple: #973DDA;
  --argus-lilac:  #DBACFF;
  --argus-coral:  #FE6E4E;
  --argus-gold:   #CFC17F;
  --argus-green:  #34D399;  /* New: for positive/confirm */
  --argus-blue:   #60A5FA;  /* New: for info/calendar */

  /* Neutrals */
  --ink:  #212529;
  --line: #e9ecef;
  --chip: #f8f9fa;

  /* Spacing & Layout */
  --gap: 16px;
  --radius: 8px;
  
  /* Dynamic Tile Variables */
  --tile-accent: var(--argus-purple);
  --accent-alpha: 8%;
  --accent-bd:    50%;
}

body {
  font-family: Inter, system-ui, -apple-system, sans-serif;
  background-color: #f3f4f6;
  color: var(--ink);
}

/* ==========================================================================
   2. TOP NAVIGATION BAR
   ========================================================================== */
.topbar {
  display: flex; 
  align-items: center; 
  gap: 16px;
  padding: 10px 16px; 
  background: #fff; 
  border-bottom: 1px solid var(--line);
  border-image: linear-gradient(90deg, var(--argus-purple), var(--argus-lilac)) 1;
  border-bottom-width: 2px;
  height: 56px;
  position: sticky;
  top: 0;
  z-index: 1000;
}

.topbar .brand { 
  font-weight: 700; 
  letter-spacing: .5px; 
  display: flex; 
  align-items: center; 
  gap: .5rem;
  color: var(--ink);
  text-decoration: none;
  margin-right: 16px;
}

.topbar .tabs { 
  display: flex; 
  gap: 6px; 
  flex-wrap: wrap; 
  margin-right: auto; 
}

.topbar .tabs .tab {
  border: 1px solid #dee2e6; 
  border-radius: 999px; 
  padding: 6px 12px; 
  background: #fff; 
  color: #495057;
  font-weight: 500; 
  cursor: pointer; 
  font-size: 0.85rem;
  text-decoration: none;
  transition: all 0.15s ease;
}

.topbar .tabs .tab:hover {
  background-color: #f8f9fa;
}

.topbar .tabs .tab.active {
  color: var(--argus-purple);
  border-color: var(--argus-purple);
  background: color-mix(in srgb, var(--argus-purple) 12%, #fff);
}

.topbar .user-section {
  display: flex; 
  align-items: center; 
  gap: 12px; 
}

.topbar .user-button {
  height: 32px;
  padding: 0 12px;
  display: inline-flex;
  align-items: center;
  gap: 8px;
  border: 1px solid #dee2e6;
  border-radius: 6px;
  color: #495057;
  background: #fff;
  font-size: 0.85rem;
  cursor: pointer;
  transition: all .15s ease;
}

.topbar .user-button:hover {
  border-color: var(--argus-purple);
  color: var(--argus-purple);
}

.topbar .user-avatar {
  width: 20px; 
  height: 20px; 
  background: #e9ecef; 
  border-radius: 50%; 
  display: flex; 
  align-items: center; 
  justify-content: center; 
  color: #6c757d; 
  font-size: 10px; 
}

.edit-mode-btn.active {
  background-color: #fff8e1;
  border-color: #ffecb3;
  color: #b45309;
}

/* ==========================================================================
   3. GRID & TILE SYSTEM
   ========================================================================== */
.layout {
  background: white;
}

.tile-card {
  --tile-bc: color-mix(in srgb, var(--tile-accent) var(--accent-bd), var(--line));
  background: white;
  border-radius: var(--radius);
  border: 1px solid var(--tile-bc);
  height: 100%;
  display: flex;
  flex-direction: column;
  overflow: hidden;
  transition: box-shadow 0.2s, border-color 0.2s;
}

.tile-card.edit-mode {
  border: 2px dashed var(--argus-purple);
  box-shadow: 0 4px 12px rgba(151, 61, 218, 0.15);
}

.tile-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 12px;
  height: 42px; 
  min-height: 42px;
  border-bottom: 1px solid var(--line);
  background-color: color-mix(in srgb, var(--tile-accent) var(--accent-alpha), white);
  user-select: none;
  font-size: 0.85rem;
}

.tile-header.cursor-grab { cursor: grab; }
.tile-header.cursor-grab:active { cursor: grabbing; }

.tile-title {
  font-weight: 600;
  font-size: 0.9rem;
  color: var(--ink);
  display: flex;
  align-items: center;
}

.tile-content {
  flex-grow: 1;
  overflow: hidden;
  position: relative;
  background: white;
}

/* Button icon style */
.btn-icon-border {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  width: 26px;
  height: 26px;
  border: 1px solid #dee2e6;
  background-color: #fff;
  border-radius: 6px;
  color: #6c757d;
  transition: all 0.15s ease;
  padding: 0;
}

.btn-icon-border:hover {
  border-color: var(--argus-purple);
  color: var(--argus-purple);
}

/* React Grid Layout Overrides */
.react-grid-item.react-grid-placeholder {
  background: rgba(151, 61, 218, 0.1) !important;
  border: 2px dashed var(--argus-purple) !important;
  border-radius: var(--radius);
}

.custom-resize-handle {
  position: absolute;
  bottom: 4px;
  right: 4px;
  width: 20px;
  height: 20px;
  cursor: se-resize;
  z-index: 1000;
  display: flex;
  align-items: center;
  justify-content: center;
  color: #adb5bd;
  opacity: 0.5;
  transition: all 0.2s;
}

.custom-resize-handle:hover {
  color: var(--argus-purple);
  opacity: 1;
}

.react-resizable-handle {
  display: none !important;
}

.tile-card.edit-mode .react-resizable-handle {
  display: flex !important;
}

.tile-card:not(.edit-mode) .custom-resize-handle {
  display: none !important;
}

/* ==========================================================================
   4. UTILITY CLASSES (Argus-specific)
   ========================================================================== */

/* Bucket color indicators */
.bucket-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  display: inline-block;
}

.bucket-dot.work { background: var(--argus-purple); }
.bucket-dot.teaching { background: var(--argus-coral); }
.bucket-dot.fitness { background: var(--argus-green); }
.bucket-dot.personal { background: var(--argus-blue); }
.bucket-dot.tutor { background: var(--argus-gold); }
```

**CSS Line Count Target**: ~250-300 lines (down from ~1000+)

---

## 1.5 Root Files

### `app.py` — Simplified:

```python
"""my-argus-app FastAPI Application"""
from pathlib import Path
from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from starlette.middleware.gzip import GZipMiddleware

from backend.routes.core import router as core_router
from backend.middleware import add_middleware
from backend.exceptions import register_exception_handlers

app = FastAPI(title="my-argus-app", version="1.0.0")
app.add_middleware(GZipMiddleware, minimum_size=1024)
add_middleware(app)
register_exception_handlers(app)

# Routes
app.include_router(core_router)

# Frontend serving
FRONTEND_DIR = Path(__file__).parent / "frontend" / "dist"
FRONTEND_INDEX = FRONTEND_DIR / "index.html"
FRONTEND_ASSETS = FRONTEND_DIR / "assets"

if FRONTEND_INDEX.exists():
    app.mount("/assets", StaticFiles(directory=FRONTEND_ASSETS), name="frontend-assets")
    
    @app.get("/")
    async def serve_frontend():
        return FileResponse(FRONTEND_INDEX)
    
    @app.get("/{full_path:path}")
    async def serve_spa_fallback(full_path: str):
        if full_path.startswith("api/"):
            return {"error": "Not found"}, 404
        return FileResponse(FRONTEND_INDEX)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="127.0.0.1", port=8000, reload=True)
```

### `requirements.txt`:

```
# FastAPI and server
fastapi>=0.115
uvicorn[standard]>=0.30
orjson>=3.10
pydantic-settings>=2.0

# Databricks
databricks-sql-connector>=2.9
databricks-sdk>=0.33

# Data processing (minimal)
pandas>=2.2

# HTTP client
httpx>=0.28
```

### `frontend/package.json`:

```json
{
  "name": "my-argus-frontend",
  "version": "1.0.0",
  "type": "module",
  "scripts": {
    "dev": "vite",
    "build": "vite build",
    "preview": "vite preview"
  },
  "dependencies": {
    "axios": "^1.6.0",
    "bootstrap": "^5.3.0",
    "bootstrap-icons": "^1.11.0",
    "clsx": "^2.0.0",
    "react": "^18.2.0",
    "react-bootstrap": "^2.9.0",
    "react-dom": "^18.2.0",
    "react-grid-layout": "^1.4.0",
    "react-router-dom": "^6.20.0"
  },
  "devDependencies": {
    "@vitejs/plugin-react": "^4.2.0",
    "vite": "^5.0.0"
  }
}
```

---

## 1.6 Verification Checklist

- [ ] `cd frontend && npm install && npm run build` succeeds
- [ ] `python app.py` starts without errors
- [ ] Browser shows rebranded topbar with "MY-ARGUS" title
- [ ] Home page shows welcome message
- [ ] No console errors
- [ ] CSS file is under 350 lines
- [ ] No references to "codametrix", "CMX", or work-specific modules

---

## Next: [Phase 2: Databricks Plumbing](./02-phase-2-databricks-plumbing.md)
