# Backend Architecture

## Overview

The Argus backend is a FastAPI application with PostgreSQL database, providing APIs for:
- **Authentication** (Google OAuth 2.0)
- **Entities** (Tasks, Events, Messages, Notes)
- **Classification** (Spheres, Scopes)
- **AI Optimization** (Argus runs and decisions)

---

## Database Schema

### Core Entity Tables

All entity tables use **composite HASH partitioning** by `(user_id, scope_id)` to enable efficient queries within a user's organizational structure.

#### Events Table

```sql
CREATE TABLE events (
    event_id            TEXT NOT NULL,
    user_id             BIGINT NOT NULL,
    scope_id            TEXT NOT NULL DEFAULT '_unclassified',
    PRIMARY KEY (user_id, scope_id, event_id),
    
    -- Core content
    title               TEXT NOT NULL,
    description         TEXT,
    location            TEXT,
    
    -- Classification
    sphere_id           TEXT,
    
    -- Timing
    start_time          TIMESTAMP NOT NULL,
    end_time            TIMESTAMP,
    is_all_day          BOOLEAN DEFAULT false,
    timezone            TEXT,
    recurrence_rule     TEXT,
    
    -- Type & Status
    event_type          TEXT DEFAULT 'event',
    status              TEXT DEFAULT 'confirmed',
    
    -- Google Calendar sync
    gcal_id             TEXT,
    gcal_etag           TEXT,
    gcal_html_link      TEXT,
    gcal_status         TEXT,
    gcal_organizer      JSONB,
    gcal_attendees      JSONB,
    gcal_reminders      JSONB,
    gcal_last_synced    TIMESTAMP,
    
    -- Argus state
    argus_status        TEXT DEFAULT 'active',
    archived_at         TIMESTAMP,
    deleted_at          TIMESTAMP,
    
    -- Classification metadata
    classification_source       TEXT,
    classification_confidence   FLOAT,
    classified_at              TIMESTAMP,
    ai_suggested_sphere_id     TEXT,
    ai_suggested_scope_id      TEXT,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP
) PARTITION BY HASH (user_id, scope_id);
```

**Key Points:**
- `event_id` is TEXT (UUID format: `evt_xxxxxxxxxxxx`)
- `scope_id` defaults to `'_unclassified'` for partitioning
- Changing `scope_id` requires DELETE + INSERT (partition key change)

---

### Entity History Table

The `entity_history` table provides a complete audit trail of all changes to any entity.

```sql
CREATE TABLE entity_history (
    history_id          BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    -- Which entity changed
    entity_type         TEXT NOT NULL,  -- 'message', 'task', 'event', 'note', 'decision'
    entity_id           TEXT NOT NULL,
    
    -- What changed
    change_type         TEXT NOT NULL,  -- 'created', 'updated', 'deleted', 'restored', 'classified', 'reclassified'
    field_name          TEXT,           -- Which field changed (e.g., 'title', 'scope_id')
    old_value           JSONB,          -- Previous value
    new_value           JSONB,          -- New value
    
    -- Who/what made the change
    change_source       TEXT NOT NULL,  -- 'user', 'ai', 'rule', 'gmail_sync', 'gcal_sync', 'system', 'decision'
    decision_id         TEXT,           -- Link to Argus decision if AI-driven
    changed_by_user_id  BIGINT,
    
    -- Additional context
    change_reason       TEXT,
    
    -- Timestamp
    created_at          TIMESTAMP DEFAULT NOW()
);
```

**Change Sources:**
| Source | Description |
|--------|-------------|
| `user` | Manual change by the user |
| `ai` | AI/Argus optimization |
| `rule` | Classification rule applied |
| `gmail_sync` | Gmail sync operation |
| `gcal_sync` | Google Calendar sync |
| `system` | System automation |
| `decision` | Applied Argus decision |

---

## Events API

### Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/events` | List events with filters |
| GET | `/api/events/{event_id}` | Get single event |
| POST | `/api/events` | Create new event |
| PUT | `/api/events/{event_id}` | Update event |
| DELETE | `/api/events/{event_id}` | Delete event |
| GET | `/api/events/{event_id}/history` | Get event change history |

### Create Event

**POST** `/api/events`

```json
{
  "title": "Team Meeting",
  "description": "Weekly sync",
  "start_time": "2026-02-24T10:00:00",
  "end_time": "2026-02-24T11:00:00",
  "is_all_day": false,
  "location": "Conference Room A",
  "sphere_id": "sph_work",
  "scope_id": "scp_project_alpha",
  "event_type": "meeting",
  "status": "confirmed"
}
```

**Response:**
```json
{
  "success": true,
  "event_id": "evt_5b689e876a86"
}
```

**History Recording:**
When an event is created, a history entry is recorded:
```sql
INSERT INTO entity_history (
    user_id, entity_type, entity_id, change_type, field_name,
    old_value, new_value, change_source, changed_by_user_id, change_reason
) VALUES (
    1, 'event', 'evt_5b689e876a86', 'created', 'event',
    NULL, '{"title": "Team Meeting", "scope_id": "scp_project_alpha", ...}',
    'user', 1, 'Event created'
)
```

### Update Event

**PUT** `/api/events/{event_id}`

```json
{
  "title": "Team Standup",
  "scope_id": "scp_project_beta"
}
```

**History Recording:**
Each changed field gets its own history entry:

```sql
-- Title change
INSERT INTO entity_history (...) VALUES (
    1, 'event', 'evt_5b689e876a86', 'updated', 'title',
    '"Team Meeting"', '"Team Standup"', 'user', 1, 'Updated title'
);

-- Scope change (classified)
INSERT INTO entity_history (...) VALUES (
    1, 'event', 'evt_5b689e876a86', 'classified', 'scope_id',
    '"scp_project_alpha"', '"scp_project_beta"', 'user', 1, 'Updated scope_id'
);
```

**Scope Change Handling:**
Since `scope_id` is part of the partition key, changing it requires:
1. DELETE from old partition
2. INSERT into new partition
3. History is recorded before the delete

### Get Event History

**GET** `/api/events/{event_id}/history`

**Response:**
```json
[
  {
    "history_id": 42,
    "entity_type": "event",
    "entity_id": "evt_5b689e876a86",
    "change_type": "classified",
    "field_name": "scope_id",
    "old_value": "scp_project_alpha",
    "new_value": "scp_project_beta",
    "change_source": "user",
    "changed_by_user_id": 1,
    "change_reason": "Updated scope_id",
    "created_at": "2026-02-01T15:30:00Z"
  },
  {
    "history_id": 41,
    "entity_type": "event",
    "entity_id": "evt_5b689e876a86",
    "change_type": "created",
    "field_name": "event",
    "old_value": null,
    "new_value": {"title": "Team Meeting", ...},
    "change_source": "user",
    "changed_by_user_id": 1,
    "change_reason": "Event created",
    "created_at": "2026-02-01T14:00:00Z"
  }
]
```

---

## Code Structure

### Backend Files

```
backend/
├── routes/
│   └── events.py          # Event CRUD + history endpoints
├── models/
│   └── events.py          # Pydantic models (EventCreate, EventUpdate, Event)
├── queries/
│   └── events.py          # SQL query builders
└── services/
    └── (no event service yet)
```

### Key Functions in `routes/events.py`

| Function | Purpose |
|----------|---------|
| `create_event()` | Create event + record 'created' history |
| `update_event()` | Update event + record history per field |
| `delete_event()` | Delete event + record 'deleted' history |
| `get_event_history()` | Fetch history from entity_history table |

### History Recording Pattern

```python
from psycopg2.extras import Json as PgJson

# Record a field change
await run_sql(
    conn,
    """
    INSERT INTO entity_history (
        user_id, entity_type, entity_id, change_type, field_name,
        old_value, new_value, change_source, changed_by_user_id, change_reason
    ) VALUES (
        %(user_id)s, 'event', %(entity_id)s, %(change_type)s, %(field_name)s,
        %(old_value)s, %(new_value)s, 'user', %(user_id)s, %(reason)s
    )
    """,
    {
        "user_id": user_id,
        "entity_id": event_id,
        "change_type": "updated",  # or 'classified' for scope/sphere changes
        "field_name": "title",
        "old_value": PgJson("Old Title"),
        "new_value": PgJson("New Title"),
        "reason": "Updated title",
    }
)
```

**Important:** Use `PgJson()` wrapper for JSONB fields to ensure proper serialization.

---

## Future: AI/Argus Integration

Currently, Argus only handles **tasks**. To enable AI optimization of events:

1. Add `_create_event()` helper in `routes/argus.py`
2. Add `_update_event()` helper in `routes/argus.py`
3. Add event handling in `action_decision()` function
4. Set `change_source='ai'` when recording history

Example AI-created event history:
```sql
INSERT INTO entity_history (...) VALUES (
    1, 'event', 'evt_xxx', 'created', 'event',
    NULL, '{"title": "Follow-up meeting", ...}',
    'ai', 1, 'Argus suggested scheduling follow-up'
);
```
