# Phase 2: Databricks Plumbing

**Goal**: Establish reliable Databricks connectivity for my-argus-app with health checks, create the core schema, and verify the data pipeline works end-to-end.

---

## 2.1 Environment Setup

### Local Development (`.env` file):

```bash
# Databricks connection
DATABRICKS_HOST=https://your-workspace.cloud.databricks.com
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/your-warehouse-id
DATABRICKS_TOKEN=dapi-your-personal-access-token

# Optional: For local development
UVICORN_HOST=127.0.0.1
UVICORN_PORT=8000
```

### Databricks Apps (`app.yaml`):

```yaml
command:
  - uvicorn
  - app:app
  - --host=0.0.0.0
  - --port=8000

env:
  - name: DATABRICKS_HOST
    value: "{{DATABRICKS_HOST}}"
  - name: DATABRICKS_HTTP_PATH
    valueFrom: "my-argus-sql-warehouse-path"
```

---

## 2.2 Enhanced Health Check Endpoints

### `backend/routes/core.py`:

```python
"""Core routes: health checks and user info."""
import os
import asyncio
from datetime import datetime
from fastapi import APIRouter, Depends, HTTPException
from backend.dependencies import get_auth_token, get_db_connection
from backend.queries.exec import run_sql

router = APIRouter(tags=["core"])


@router.get("/api/health")
async def health():
    """Basic health check - no auth required."""
    return {
        "status": "ok",
        "app": "my-argus-app",
        "version": "1.0.0",
        "timestamp": datetime.utcnow().isoformat()
    }


@router.get("/api/health/db")
async def health_db(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Database connectivity check.
    Returns connection status and basic info.
    """
    try:
        # Simple connectivity test
        result = await run_sql(conn, "SELECT 1 as ok, current_timestamp() as ts")
        
        return {
            "status": "ok",
            "database": "connected",
            "mode": auth["mode"],
            "timestamp": result[0]["ts"] if result else None
        }
    except asyncio.TimeoutError:
        raise HTTPException(504, "Database query timed out")
    except Exception as e:
        raise HTTPException(503, f"Database connection failed: {str(e)}")


@router.get("/api/health/schema")
async def health_schema(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Verify my_argus schema exists and tables are accessible.
    """
    required_tables = ["buckets", "goals", "calendar_events", "decisions"]
    
    try:
        # Check each table
        results = {}
        for table in required_tables:
            try:
                count_result = await run_sql(
                    conn, 
                    f"SELECT COUNT(*) as cnt FROM my_argus.{table}"
                )
                results[table] = {
                    "status": "ok",
                    "row_count": count_result[0]["cnt"]
                }
            except Exception as e:
                results[table] = {
                    "status": "missing",
                    "error": str(e)
                }
        
        all_ok = all(r["status"] == "ok" for r in results.values())
        
        return {
            "status": "ok" if all_ok else "partial",
            "schema": "my_argus",
            "tables": results
        }
    except Exception as e:
        raise HTTPException(503, f"Schema check failed: {str(e)}")


@router.get("/api/me")
async def me(auth: dict = Depends(get_auth_token)):
    """Return current user info."""
    return {
        "mode": auth["mode"],
        "authenticated": True,
        "timestamp": datetime.utcnow().isoformat()
    }
```

---

## 2.3 Create my_argus Schema

### `sql/schema/00_create_schema.sql`:

```sql
-- Create the my_argus schema (catalog.schema pattern)
-- Run this once in Databricks SQL Editor

CREATE SCHEMA IF NOT EXISTS my_argus
COMMENT 'my-argus-app: Personal Operating System for Life';
```

### `sql/schema/01_buckets.sql`:

```sql
-- Buckets: Life domains that organize all inputs
CREATE TABLE IF NOT EXISTS my_argus.buckets (
    id STRING NOT NULL,
    name STRING NOT NULL,
    category STRING NOT NULL,  -- 'work', 'teaching', 'fitness', 'personal', etc.
    color STRING,              -- Hex color for UI
    icon STRING,               -- Bootstrap icon class
    
    -- Importance & preferences
    importance INT DEFAULT 50,  -- 0-100, higher = more important
    active_hours_start INT,     -- Hour of day (0-23) when this bucket is typically active
    active_hours_end INT,
    
    -- Metadata
    description STRING,
    is_archived BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP DEFAULT current_timestamp(),
    updated_at TIMESTAMP DEFAULT current_timestamp(),
    
    PRIMARY KEY (id)
)
USING DELTA
COMMENT 'Life domains that organize all inputs';

-- Seed default buckets
MERGE INTO my_argus.buckets AS target
USING (
    SELECT * FROM VALUES
        ('work', 'Work', 'work', '#973DDA', 'bi-briefcase', 80, 9, 18, 'Professional work'),
        ('teaching', 'Teaching', 'teaching', '#FE6E4E', 'bi-mortarboard', 70, 9, 17, 'Academic teaching'),
        ('fitness', 'Fitness', 'fitness', '#34D399', 'bi-heart-pulse', 60, 6, 21, 'Health and exercise'),
        ('personal', 'Personal', 'personal', '#60A5FA', 'bi-house', 50, 0, 23, 'Personal life'),
        ('tutor', 'Tutor', 'tutor', '#CFC17F', 'bi-people', 65, 17, 22, 'Residential tutor role')
    AS source(id, name, category, color, icon, importance, active_hours_start, active_hours_end, description)
) AS source
ON target.id = source.id
WHEN NOT MATCHED THEN INSERT *;
```

### `sql/schema/02_goals.sql`:

```sql
-- Goals: Long-term intentions and weekly priorities
CREATE TABLE IF NOT EXISTS my_argus.goals (
    id STRING NOT NULL,
    bucket_id STRING,           -- NULL for cross-bucket goals
    type STRING NOT NULL,       -- 'long_term', 'weekly', 'standing_rule'
    
    -- Content
    title STRING NOT NULL,
    description STRING,
    
    -- For weekly goals
    week_start DATE,            -- Monday of the target week
    
    -- Status
    status STRING DEFAULT 'active',  -- 'active', 'completed', 'abandoned'
    priority INT DEFAULT 50,         -- 0-100
    
    -- Metadata
    created_at TIMESTAMP DEFAULT current_timestamp(),
    updated_at TIMESTAMP DEFAULT current_timestamp(),
    completed_at TIMESTAMP,
    
    PRIMARY KEY (id)
)
USING DELTA
COMMENT 'Long-term goals, weekly priorities, and standing rules';
```

### `sql/schema/03_calendar_events.sql`:

```sql
-- Calendar Events: Synced from Google Calendar
CREATE TABLE IF NOT EXISTS my_argus.calendar_events (
    id STRING NOT NULL,
    external_id STRING,          -- Google Calendar event ID
    calendar_id STRING,          -- Source calendar identifier
    
    -- Event details
    title STRING NOT NULL,
    description STRING,
    location STRING,
    
    -- Timing
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP NOT NULL,
    is_all_day BOOLEAN DEFAULT FALSE,
    timezone STRING DEFAULT 'America/New_York',
    
    -- Recurrence
    recurrence_rule STRING,      -- RRULE string
    recurring_event_id STRING,   -- Parent event ID for instances
    
    -- Classification
    bucket_id STRING,            -- Assigned bucket
    bucket_confidence FLOAT,     -- ML confidence score (0-1)
    is_bucket_manual BOOLEAN DEFAULT FALSE,  -- User overrode classification
    
    -- Status
    status STRING DEFAULT 'confirmed',  -- 'confirmed', 'tentative', 'cancelled'
    response_status STRING,             -- 'needsAction', 'declined', 'tentative', 'accepted'
    
    -- Sync metadata
    sync_source STRING DEFAULT 'google',
    synced_at TIMESTAMP DEFAULT current_timestamp(),
    raw_data STRING,             -- JSON blob of original event
    
    -- Metadata
    created_at TIMESTAMP DEFAULT current_timestamp(),
    updated_at TIMESTAMP DEFAULT current_timestamp(),
    
    PRIMARY KEY (id)
)
USING DELTA
COMMENT 'Calendar events synced from external sources';

-- Index for time-based queries
CREATE INDEX IF NOT EXISTS idx_calendar_events_time 
ON my_argus.calendar_events (start_time, end_time);
```

### `sql/schema/04_decisions.sql`:

```sql
-- Decisions: Suggestions and user responses
CREATE TABLE IF NOT EXISTS my_argus.decisions (
    id STRING NOT NULL,
    
    -- Context
    bucket_id STRING,
    source_type STRING NOT NULL,  -- 'calendar', 'email', 'system'
    source_id STRING,             -- Reference to source (event_id, email_id, etc.)
    
    -- The decision
    decision_type STRING NOT NULL,  -- 'approve_event', 'reschedule', 'bucket_assign', etc.
    prompt_text STRING NOT NULL,    -- Human-readable prompt
    options STRING,                 -- JSON array of options (for non-binary)
    
    -- User response
    status STRING DEFAULT 'pending',  -- 'pending', 'approved', 'rejected', 'snoozed'
    response_value STRING,            -- The chosen option
    response_note STRING,             -- User's note/reason
    
    -- Timing
    created_at TIMESTAMP DEFAULT current_timestamp(),
    expires_at TIMESTAMP,             -- After this, decision auto-resolves
    responded_at TIMESTAMP,
    
    -- Learning
    was_correct BOOLEAN,              -- User feedback: was this suggestion helpful?
    
    PRIMARY KEY (id)
)
USING DELTA
COMMENT 'Suggestions from the system and user responses';
```

---

## 2.4 Backend Routes for Schema Verification

### `backend/routes/setup.py`:

```python
"""Setup routes: Schema creation and verification."""
from fastapi import APIRouter, Depends, HTTPException
from backend.dependencies import get_auth_token, get_db_connection
from backend.queries.exec import run_sql

router = APIRouter(prefix="/api/setup", tags=["setup"])


@router.post("/verify-schema")
async def verify_schema(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Verify all required tables exist and are accessible.
    Returns status of each table.
    """
    tables = {
        "buckets": "SELECT id, name, category FROM my_argus.buckets LIMIT 1",
        "goals": "SELECT id, title, type FROM my_argus.goals LIMIT 1",
        "calendar_events": "SELECT id, title, start_time FROM my_argus.calendar_events LIMIT 1",
        "decisions": "SELECT id, decision_type, status FROM my_argus.decisions LIMIT 1"
    }
    
    results = {}
    for table_name, query in tables.items():
        try:
            await run_sql(conn, query, timeout_sec=10)
            results[table_name] = {"status": "ok"}
        except Exception as e:
            results[table_name] = {"status": "error", "message": str(e)}
    
    all_ok = all(r["status"] == "ok" for r in results.values())
    
    return {
        "status": "ok" if all_ok else "incomplete",
        "tables": results,
        "next_step": None if all_ok else "Run schema creation SQL in Databricks"
    }


@router.get("/buckets")
async def get_buckets(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Get all active buckets."""
    query = """
        SELECT id, name, category, color, icon, importance, description
        FROM my_argus.buckets
        WHERE is_archived = FALSE
        ORDER BY importance DESC
    """
    return await run_sql(conn, query)
```

Add to `app.py`:

```python
from backend.routes.setup import router as setup_router
app.include_router(setup_router)
```

---

## 2.5 Frontend Health Check Component

### `frontend/src/components/HealthCheck.jsx`:

```jsx
import React, { useState, useEffect } from 'react';
import api from '../services/api';

const HealthCheck = () => {
  const [health, setHealth] = useState(null);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    const checkHealth = async () => {
      try {
        const [basic, db, schema] = await Promise.all([
          api.get('/health'),
          api.get('/health/db').catch(e => ({ status: 'error', error: e.message })),
          api.get('/health/schema').catch(e => ({ status: 'error', error: e.message }))
        ]);
        
        setHealth({ basic, db, schema });
      } catch (e) {
        setHealth({ error: e.message });
      } finally {
        setLoading(false);
      }
    };
    
    checkHealth();
  }, []);

  if (loading) {
    return <div className="text-center py-3"><small className="text-muted">Checking system health...</small></div>;
  }

  const StatusBadge = ({ status }) => {
    const colors = { ok: 'success', partial: 'warning', error: 'danger', missing: 'secondary' };
    return <span className={`badge bg-${colors[status] || 'secondary'}`}>{status}</span>;
  };

  return (
    <div className="card">
      <div className="card-header d-flex justify-content-between align-items-center">
        <span>System Health</span>
        <StatusBadge status={health.db?.status || 'error'} />
      </div>
      <div className="card-body">
        <table className="table table-sm mb-0">
          <tbody>
            <tr>
              <td>API</td>
              <td><StatusBadge status={health.basic?.status || 'error'} /></td>
            </tr>
            <tr>
              <td>Database</td>
              <td><StatusBadge status={health.db?.status || 'error'} /></td>
            </tr>
            <tr>
              <td>Schema</td>
              <td><StatusBadge status={health.schema?.status || 'error'} /></td>
            </tr>
          </tbody>
        </table>
        
        {health.schema?.tables && (
          <div className="mt-3">
            <small className="text-muted">Tables:</small>
            <div className="d-flex flex-wrap gap-1 mt-1">
              {Object.entries(health.schema.tables).map(([name, info]) => (
                <span 
                  key={name} 
                  className={`badge bg-${info.status === 'ok' ? 'light text-dark' : 'danger'}`}
                >
                  {name}
                </span>
              ))}
            </div>
          </div>
        )}
      </div>
    </div>
  );
};

export default HealthCheck;
```

---

## 2.6 Verification Steps

### Step 1: Run Schema SQL

1. Open Databricks SQL Editor
2. Execute each SQL file in order:
   - `00_create_schema.sql`
   - `01_buckets.sql`
   - `02_goals.sql`
   - `03_calendar_events.sql`
   - `04_decisions.sql`

### Step 2: Verify via API

```bash
# Basic health
curl http://localhost:8000/api/health

# Database connectivity
curl http://localhost:8000/api/health/db

# Schema verification
curl http://localhost:8000/api/health/schema

# Get seeded buckets
curl http://localhost:8000/api/setup/buckets
```

### Step 3: Expected Responses

```json
// /api/health/db
{
  "status": "ok",
  "database": "connected",
  "mode": "local",
  "timestamp": "2024-01-15T10:30:00.000Z"
}

// /api/health/schema
{
  "status": "ok",
  "schema": "my_argus",
  "tables": {
    "buckets": {"status": "ok", "row_count": 5},
    "goals": {"status": "ok", "row_count": 0},
    "calendar_events": {"status": "ok", "row_count": 0},
    "decisions": {"status": "ok", "row_count": 0}
  }
}

// /api/setup/buckets
[
  {"id": "work", "name": "Work", "category": "work", "color": "#973DDA", ...},
  {"id": "teaching", "name": "Teaching", "category": "teaching", "color": "#FE6E4E", ...},
  ...
]
```

---

## 2.7 Phase 2 Checklist

- [ ] `.env` file configured with Databricks credentials
- [ ] Schema SQL files executed in Databricks
- [ ] `/api/health` returns `{"status": "ok"}`
- [ ] `/api/health/db` returns `{"database": "connected"}`
- [ ] `/api/health/schema` shows all tables as "ok"
- [ ] `/api/setup/buckets` returns seeded bucket data
- [ ] Frontend HealthCheck component displays green status

---

## Next: [Phase 3: Calendar Module](./03-phase-3-calendar-module.md)
