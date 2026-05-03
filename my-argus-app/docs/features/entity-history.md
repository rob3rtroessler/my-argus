# Entity History System

## Overview

The entity history system provides a complete audit trail of all changes to entities (tasks, events, messages, notes) in Argus. Every create, update, delete, and classification operation is recorded with context about who or what made the change.

---

## Why Entity History?

1. **Transparency** - Users can see exactly what changed and when
2. **AI Accountability** - Track which changes were made by Argus AI vs humans
3. **Debugging** - Trace issues back to specific changes
4. **Undo Potential** - History enables future undo/redo functionality
5. **Learning** - AI can learn from user overrides

---

## Architecture

### Centralized History Table

All entities share a single `entity_history` table:

```sql
CREATE TABLE entity_history (
    history_id          BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    -- What changed
    entity_type         TEXT NOT NULL,  -- 'message', 'task', 'event', 'note'
    entity_id           TEXT NOT NULL,
    
    -- Change details
    change_type         TEXT NOT NULL,  -- 'created', 'updated', 'deleted', etc.
    field_name          TEXT,           -- e.g., 'title', 'scope_id'
    old_value           JSONB,
    new_value           JSONB,
    
    -- Attribution
    change_source       TEXT NOT NULL,  -- 'user', 'ai', 'rule', 'sync'
    decision_id         TEXT,           -- Links to Argus decision
    changed_by_user_id  BIGINT,
    change_reason       TEXT,
    
    created_at          TIMESTAMP DEFAULT NOW()
);
```

### Change Types

| Type | When Used |
|------|-----------|
| `created` | Entity first created |
| `updated` | Field value changed |
| `deleted` | Entity deleted (soft or hard) |
| `restored` | Entity restored from deleted |
| `classified` | Scope or sphere changed |
| `reclassified` | Classification changed again |

### Change Sources

| Source | Description |
|--------|-------------|
| `user` | Manual user action |
| `ai` | Argus AI optimization |
| `rule` | Classification rule applied |
| `gmail_sync` | Gmail sync operation |
| `gcal_sync` | Google Calendar sync |
| `system` | System automation |
| `decision` | Applied Argus decision |

---

## Recording History

### Pattern: Individual Field Changes

Each changed field gets its own history entry:

```python
# In routes/events.py update_event()
for field, new_value in updates_dict.items():
    old_value = existing_event.get(field)
    
    if old_value != new_value:
        change_type = "classified" if field in ("scope_id", "sphere_id") else "updated"
        
        await run_sql(conn, """
            INSERT INTO entity_history (
                user_id, entity_type, entity_id, change_type, field_name,
                old_value, new_value, change_source, changed_by_user_id, change_reason
            ) VALUES (
                %(user_id)s, 'event', %(entity_id)s, %(change_type)s, %(field_name)s,
                %(old_value)s, %(new_value)s, 'user', %(user_id)s, %(reason)s
            )
        """, {
            "user_id": user_id,
            "entity_id": event_id,
            "change_type": change_type,
            "field_name": field,
            "old_value": PgJson(str(old_value) if old_value else None),
            "new_value": PgJson(str(new_value) if new_value else None),
            "reason": f"Updated {field}",
        })
```

### Pattern: Creation Record

For created entities, store a summary in `new_value`:

```python
await run_sql(conn, """
    INSERT INTO entity_history (...) VALUES (
        %(user_id)s, 'event', %(entity_id)s, 'created', 'event',
        NULL, %(new_value)s, 'user', %(user_id)s, 'Event created'
    )
""", {
    "user_id": user_id,
    "entity_id": event_id,
    "new_value": PgJson({
        "title": event_dict.get("title"),
        "scope_id": event_dict.get("scope_id"),
        "sphere_id": event_dict.get("sphere_id"),
        "start_time": str(event_dict.get("start_time")),
        "status": event_dict.get("status"),
    }),
})
```

### Pattern: Deletion Record

Store a summary in `old_value` before deleting:

```python
await run_sql(conn, """
    INSERT INTO entity_history (...) VALUES (
        %(user_id)s, 'event', %(entity_id)s, 'deleted', 'event',
        %(old_value)s, NULL, 'user', %(user_id)s, 'Event deleted'
    )
""", {
    "user_id": user_id,
    "entity_id": event_id,
    "old_value": PgJson({
        "title": existing_event.get("title"),
        "scope_id": existing_event.get("scope_id"),
        # ... key fields
    }),
})
```

---

## Querying History

### Get History for an Entity

```sql
SELECT * FROM entity_history
WHERE user_id = 1 
  AND entity_type = 'event'
  AND entity_id = 'evt_abc123'
ORDER BY created_at DESC;
```

### Get All Changes by Source

```sql
SELECT * FROM entity_history
WHERE user_id = 1 
  AND change_source = 'ai'
ORDER BY created_at DESC
LIMIT 50;
```

### Get Recent Classification Changes

```sql
SELECT * FROM entity_history
WHERE user_id = 1 
  AND change_type IN ('classified', 'reclassified')
ORDER BY created_at DESC
LIMIT 20;
```

---

## Frontend Display

### History Section in Detail Modals

```jsx
<div className="reasoning-history-card">
  <button 
    className="reasoning-history-header"
    onClick={() => setHistoryExpanded(!historyExpanded)}
  >
    <i className="bi bi-clock-history"></i>
    <span>Change History</span>
    <span>{historyCount} changes</span>
  </button>
  
  {historyExpanded && (
    <div className="reasoning-timeline">
      {entityHistory.map((entry) => (
        <HistoryEntry key={entry.history_id} entry={entry} />
      ))}
    </div>
  )}
</div>
```

### Source Attribution Icons

```jsx
const getSourceIcon = (source) => {
  switch (source) {
    case 'ai':
    case 'argus':
      return <ArgusIcon size={12} />;
    case 'rule':
      return <i className="bi bi-gear-fill" />;
    case 'user':
    default:
      return <i className="bi bi-person" />;
  }
};
```

---

## Comparison: entity_history vs reasoning_history

| Aspect | entity_history (Events) | reasoning_history (Tasks) |
|--------|------------------------|---------------------------|
| Storage | Separate table | JSONB field on task |
| Scope | All entity types | Tasks only |
| Granularity | Per-field changes | Per-update snapshots |
| AI Tracking | `change_source` column | `input_type` in entry |
| Querying | SQL queries | JSON parsing |

**Recommendation:** Migrate tasks to use `entity_history` for consistency.

---

## Future Enhancements

1. **Bulk History View** - See all changes across entities in a session
2. **History Search** - Full-text search across change reasons
3. **Undo/Redo** - Use history to restore previous states
4. **Change Notifications** - Alert on significant AI changes
5. **Analytics** - Track AI vs user change ratios
6. **Retention Policy** - Archive old history entries
