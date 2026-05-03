# Calendar Module

## Overview

The Calendar module provides a weekly calendar view for managing events. It supports:
- **Event Management** - Create, view, edit, delete events
- **Click-Drag Creation** - Drag on time grid to create events with preset times
- **Task Integration** - Display scheduled tasks on the calendar
- **Scope Filtering** - Filter events by active scope from sidebar
- **History Tracking** - Full audit trail of all event changes

---

## Architecture

### Backend Files

```
backend/
├── routes/
│   └── events.py              # Event CRUD + history endpoints
├── models/
│   └── events.py              # Pydantic models (EventCreate, EventUpdate, Event)
└── queries/
    └── events.py              # SQL query builders
```

### Frontend Files

```
frontend/src/
├── pages/
│   └── CalendarPage.jsx       # Main calendar view
├── components/calendar/
│   ├── EventDetailModal.jsx   # Event detail/edit modal
│   ├── DayColumn.jsx          # Single day column
│   └── TimeGrid.jsx           # Hour grid with event blocks
└── services/
    └── eventApiService.js     # API client with snake_case/camelCase conversion
```

---

## Database Schema

### Events Table

```sql
CREATE TABLE events (
    event_id                TEXT NOT NULL,
    user_id                 BIGINT NOT NULL,
    scope_id                TEXT NOT NULL DEFAULT '_unclassified',
    PRIMARY KEY (user_id, scope_id, event_id),
    
    -- Core content
    title                   TEXT NOT NULL,
    description             TEXT,
    location                TEXT,
    
    -- Classification
    sphere_id               TEXT,
    
    -- Timing
    start_time              TIMESTAMP NOT NULL,
    end_time                TIMESTAMP,
    is_all_day              BOOLEAN DEFAULT false,
    timezone                TEXT,
    recurrence_rule         TEXT,
    
    -- Type & Status
    event_type              TEXT DEFAULT 'event',
    status                  TEXT DEFAULT 'confirmed',
    
    -- Google Calendar (for synced events)
    gcal_id                 TEXT,
    gcal_etag               TEXT,
    gcal_html_link          TEXT,
    gcal_status             TEXT,
    gcal_organizer          JSONB,
    gcal_attendees          JSONB,
    gcal_reminders          JSONB,
    gcal_last_synced        TIMESTAMP,
    
    -- Argus State
    argus_status            TEXT DEFAULT 'active',
    archived_at             TIMESTAMP,
    deleted_at              TIMESTAMP,
    
    -- Classification metadata
    classification_source   TEXT,
    classification_confidence FLOAT,
    classified_at           TIMESTAMP,
    ai_suggested_sphere_id  TEXT,
    ai_suggested_scope_id   TEXT,
    
    -- Provenance
    created_by_decision_id  TEXT,
    source                  TEXT,
    source_id               TEXT,
    
    -- Timestamps
    created_at              TIMESTAMP DEFAULT NOW(),
    updated_at              TIMESTAMP
) PARTITION BY HASH (user_id, scope_id);
```

**Key Design Decisions:**
- **Partition Key**: `scope_id` enables efficient queries per scope but requires DELETE+INSERT for reclassification
- **Google Calendar Ready**: `gcal_*` columns prepared for future sync
- **Event Types**: `event`, `meeting`, `reminder`, `deadline`, `work_block`, `personal_block`
- **Status Options**: `confirmed`, `tentative`, `cancelled`

---

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/events` | List events with filters |
| GET | `/api/events/{id}` | Get single event |
| POST | `/api/events` | Create new event |
| PUT | `/api/events/{id}` | Update event (with history) |
| DELETE | `/api/events/{id}` | Delete event (with history) |
| GET | `/api/events/{id}/history` | Get event change history |

### Filtering Events

```javascript
// Get events for a date range
await eventApiService.getByDateRange(startDate, endDate);

// Get events by scope
await eventApiService.getByScope('scp_work_projects');

// Get all events with filters
const events = await eventsApi.getAll({
  scope_id: 'scp_work',
  status: 'confirmed',
  start_after: '2026-02-01T00:00:00',
  start_before: '2026-02-28T23:59:59',
  include_cancelled: false,
  limit: 100
});
```

---

## Pydantic Models

### EventCreate

```python
class EventCreate(BaseModel):
    title: str
    description: Optional[str] = None
    location: Optional[str] = None
    
    # Timing
    start_time: datetime
    end_time: Optional[datetime] = None
    is_all_day: Optional[bool] = False
    timezone: Optional[str] = None
    recurrence_rule: Optional[str] = None
    
    # Classification
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    
    # Type & Status
    event_type: Optional[str] = "event"
    status: Optional[str] = "confirmed"
```

### EventUpdate

All fields optional for partial updates:

```python
class EventUpdate(BaseModel):
    title: Optional[str] = None
    description: Optional[str] = None
    location: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    is_all_day: Optional[bool] = None
    sphere_id: Optional[str] = None
    scope_id: Optional[str] = None
    event_type: Optional[str] = None
    status: Optional[str] = None
```

---

## History Tracking

Every change to an event is recorded in `entity_history`.

### Create Event

```python
await run_sql(conn, """
    INSERT INTO entity_history (
        user_id, entity_type, entity_id, change_type, field_name,
        old_value, new_value, change_source, changed_by_user_id, change_reason
    ) VALUES (
        %(user_id)s, 'event', %(entity_id)s, 'created', 'event',
        NULL, %(new_value)s, 'user', %(user_id)s, 'Event created'
    )
""", {
    "new_value": PgJson({
        "title": event_dict.get("title"),
        "scope_id": event_dict.get("scope_id"),
        "sphere_id": event_dict.get("sphere_id"),
        "start_time": str(event_dict.get("start_time")),
        "status": event_dict.get("status", "confirmed"),
    }),
})
```

### Update Event (Per-Field Tracking)

```python
# Record history for each changed field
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
            "field_name": field,
            "old_value": PgJson(old_value),
            "new_value": PgJson(new_value),
            "reason": f"Updated {field}",
        })
```

### Delete Event

```python
# Record deletion with full event snapshot
await run_sql(conn, """
    INSERT INTO entity_history (
        user_id, entity_type, entity_id, change_type, field_name,
        old_value, new_value, change_source, changed_by_user_id, change_reason
    ) VALUES (
        %(user_id)s, 'event', %(entity_id)s, 'deleted', 'event',
        %(old_value)s, NULL, 'user', %(user_id)s, 'Event deleted'
    )
""", {
    "old_value": PgJson({
        "title": existing_event.get("title"),
        "scope_id": existing_event.get("scope_id"),
        "start_time": str(existing_event.get("start_time")),
        "status": existing_event.get("status"),
    }),
})
```

### Partition Key Handling

Since `scope_id` is part of the partition key, changing scope requires DELETE + INSERT:

```python
if scope_changed:
    # Delete from old partition
    await run_sql(conn, """
        DELETE FROM events 
        WHERE event_id = %(event_id)s AND user_id = %(user_id)s AND scope_id = %(old_scope_id)s
    """, {"event_id": event_id, "user_id": user_id, "old_scope_id": old_scope_id})
    
    # Merge updates into existing event
    existing_event["scope_id"] = new_scope_id
    existing_event["updated_at"] = datetime.utcnow()
    
    # Remove fields that shouldn't be re-inserted
    for field in ["sphere_name", "sphere_color", "scope_name", "created_at", "user_id"]:
        existing_event.pop(field, None)
    
    # Re-insert into new partition
    sql, params = event_queries.create_event_query(user_id, existing_event)
    await run_sql_returning(conn, sql, params)
```

---

## Frontend Components

### CalendarPage

The main calendar view displaying a week at a time.

```
┌─────────────────────────────────────────────────────────────────────┐
│ Calendar               Feb 1 - 7, 2026                              │
│                        [◀] [Today] [▶]           [+ Add Event]      │
├─────────────────────────────────────────────────────────────────────┤
│      │ Sun │ Mon │ Tue │ Wed │ Thu │ Fri │ Sat │                    │
│      │  1  │  2  │  3  │  4  │  5  │  6  │  7  │                    │
├──────┼─────┼─────┼─────┼─────┼─────┼─────┼─────┤                    │
│ 6 AM │     │     │     │     │     │     │     │                    │
│      │     │     │     │     │     │     │     │                    │
│ 7 AM │     │ ███ │     │     │     │     │     │   ← Event block    │
│      │     │ ███ │     │     │     │     │     │                    │
│ 8 AM │     │     │     │ ░░░ │     │     │     │   ← Task block     │
│      │     │     │     │ ░░░ │     │     │     │                    │
│ ...  │     │     │     │     │     │     │     │                    │
└──────┴─────┴─────┴─────┴─────┴─────┴─────┴─────┘                    │
```

**Features:**
- Week navigation with Today button
- Time labels (6 AM - 10 PM)
- Day columns with date headers
- Click-drag to create events
- Click event to open detail modal

### Component Hierarchy

```
CalendarPage
├── DayColumn (×7)
│   └── TimeGrid
│       ├── HourLines
│       ├── CurrentTimeIndicator
│       └── EventBlock (×n)
├── EventDetailModal (view/edit)
├── EventDetailModal (create mode)
└── TaskDetailModal (for scheduled tasks)
```

### Data Flow

```javascript
// CalendarPage loads data on mount
const loadData = async () => {
  // Events from API
  const apiEvents = await eventApiService.getAll();
  setEvents(apiEvents);
  
  // Scheduled tasks displayed as calendar items
  const tasks = await taskApiService.getAll({ include_completed: false });
  const scheduled = tasks
    .filter(task => task.scheduledStart)
    .map(task => ({
      id: `task-${task.id}`,
      taskId: task.id,
      title: task.title,
      start: task.scheduledStart,
      end: task.scheduledEnd || calculateEndTime(task),
      type: 'task',
      isTask: true,
    }));
  setScheduledTasks(scheduled);
};
```

### Click-Drag Event Creation

```javascript
// TimeGrid detects drag and calls parent
const handleCreateEventFromDrag = (date, startTime, endTime) => {
  setCreateEventDate(date);
  setCreateEventStartTime(startTime);  // e.g., "09:00"
  setCreateEventEndTime(endTime);      // e.g., "10:30"
  setShowCreateModal(true);
};

// EventDetailModal receives initial times
<EventDetailModal
  show={showCreateModal}
  isCreateMode={true}
  initialDate={createEventDate}
  initialStartTime={createEventStartTime}
  initialEndTime={createEventEndTime}
  onCreate={handleCreateEvent}
/>
```

---

## EventDetailModal

Two-panel modal for viewing/editing events (mirrors TaskDetailModal design).

### Layout

```
┌──────────────────────────────────────────────────────────────────┐
│ [◎] Event                                           [🗑] [✕]    │
├────────────────────────────────┬─────────────────────────────────┤
│ LEFT PANEL                     │ RIGHT PANEL                     │
│                                │                                 │
│ ┌────────────────────────────┐ │ Sphere                          │
│ │ Event title...             │ │ ○ Work    ○ Personal            │
│ └────────────────────────────┘ │                                 │
│                                │ Scope                           │
│ Description                    │ ○ Project Alpha                 │
│ ┌────────────────────────────┐ │ ○ Team Meetings                 │
│ │ Add details...             │ │                                 │
│ │                            │ │ Type         Status             │
│ │                            │ │ [Meeting ▾]  [Confirmed ▾]      │
│ └────────────────────────────┘ │                                 │
│                                │ Location                        │
│ History                        │ [Conference Room A         ]    │
│ ┌────────────────────────────┐ │                                 │
│ │ ▶ Change History (3)       │ │ Start Time                      │
│ │   ▶ Classified by you      │ │ [2026-02-01T09:00          ]   │
│ │   ▶ Title updated by you   │ │                                 │
│ │   ▶ Created by you         │ │ End Time                        │
│ └────────────────────────────┘ │ [2026-02-01T10:00          ]   │
│                                │                                 │
├────────────────────────────────┴─────────────────────────────────┤
│                              [Cancel] [Save Changes]             │
└──────────────────────────────────────────────────────────────────┘
```

### Event Types

```javascript
const EVENT_TYPE_CONFIG = {
  event: { label: 'Event', icon: 'bi-calendar-event', color: '#6366f1' },
  meeting: { label: 'Meeting', icon: 'bi-people', color: '#3b82f6' },
  reminder: { label: 'Reminder', icon: 'bi-bell', color: '#f59e0b' },
  deadline: { label: 'Deadline', icon: 'bi-exclamation-triangle', color: '#ef4444' },
  work_block: { label: 'Work Block', icon: 'bi-briefcase', color: '#8b5cf6' },
  personal_block: { label: 'Personal Block', icon: 'bi-person', color: '#10b981' },
};
```

### Status Configuration

```javascript
const STATUS_CONFIG = {
  confirmed: { label: 'Confirmed', icon: 'bi-check-circle', color: '#10b981' },
  tentative: { label: 'Tentative', icon: 'bi-question-circle', color: '#f59e0b' },
  cancelled: { label: 'Cancelled', icon: 'bi-x-circle', color: '#ef4444' },
};
```

---

## Event API Service

Handles snake_case (backend) ↔ camelCase (frontend) conversion.

### To Frontend

```javascript
const toFrontend = (event) => ({
  id: event.event_id,
  eventId: event.event_id,
  title: event.title,
  // Multiple time formats for compatibility
  start: event.start_time,
  end: event.end_time,
  startTime: event.start_time,
  endTime: event.end_time,
  allDay: event.is_all_day,
  // Classification
  sphereId: event.sphere_id,
  scopeId: event.scope_id,
  // Type & Status
  eventType: event.event_type,
  status: event.status,
  // Joined fields
  sphereName: event.sphere_name,
  scopeName: event.scope_name,
  scopeColor: event.scope_color,
  // Calendar compatibility
  type: 'event',
  source: event.gcal_id ? 'google' : 'argus',
});
```

### To Backend

```javascript
const toBackend = (event) => {
  const result = {};
  if (event.title !== undefined) result.title = event.title;
  if (event.startTime !== undefined) result.start_time = event.startTime;
  if (event.endTime !== undefined) result.end_time = event.endTime;
  if (event.allDay !== undefined) result.is_all_day = event.allDay;
  if (event.sphereId !== undefined) result.sphere_id = event.sphereId;
  if (event.scopeId !== undefined) result.scope_id = event.scopeId;
  if (event.eventType !== undefined) result.event_type = event.eventType;
  if (event.status !== undefined) result.status = event.status;
  return result;
};
```

---

## History Display

The EventDetailModal shows history in an expandable timeline:

```javascript
const loadEventHistory = async () => {
  const historyData = await api.get(`/events/${eventId}/history`);
  setEntityHistory(historyData || []);
};

// Render change entries
entityHistory.map((entry, idx) => {
  const oldVal = parseValue(entry.old_value);
  const newVal = parseValue(entry.new_value);
  
  return (
    <div className={`reasoning-entry ${entry.change_type}`}>
      <span className="entry-actor">
        <i className={getChangeIcon(entry.change_type)}></i>
        {getChangeLabel(entry)}
      </span>
      <span className="entry-source">
        {entry.change_source === 'ai' ? 'by Argus' : 'by you'}
      </span>
      <span className="entry-time">
        {formatDate(entry.created_at)}
      </span>
      
      {/* Expanded details */}
      {isExpanded && (
        <div className="entry-details">
          {entry.field_name}: {formatFieldValue(oldVal)} → {formatFieldValue(newVal)}
        </div>
      )}
    </div>
  );
});
```

### Change Icons

| Change Type | Icon | Description |
|-------------|------|-------------|
| `created` | `bi-plus-circle` | Event created |
| `updated` | `bi-pencil` | Field updated |
| `classified` | `bi-tag` | Scope/sphere changed |
| `deleted` | `bi-trash` | Event deleted |

---

## Session Tracking

Events are tracked in the session context for potential optimization:

```javascript
const { trackChange } = useSession();

// On create
trackChange({
  entityType: 'event',
  entityId: created.id,
  action: 'create',
  before: null,
  after: { ...payload, id: created.id },
  scopeId: payload.scopeId,
});

// On update
trackChange({
  entityType: 'event',
  entityId: eventId,
  action: 'update',
  before: beforeState,
  after: { ...beforeState, ...payload },
  scopeId: payload.scopeId,
});

// On delete
trackChange({
  entityType: 'event',
  entityId: eventId,
  action: 'delete',
  before: beforeState,
  after: null,
  scopeId: beforeState?.scopeId,
});
```

---

## Scope Filtering

Events are filtered by the active scope from the sidebar:

```javascript
// CalendarPage receives activeScopeFilter from context
const { activeScopeFilter } = useOutletContext();

// Filter displayed items
const filteredItems = useMemo(() => {
  if (!activeScopeFilter) return allItems;
  return allItems.filter(item => item.scopeId === activeScopeFilter);
}, [allItems, activeScopeFilter]);
```

---

## Future Enhancements

1. **Google Calendar Sync** - Two-way sync with Google Calendar (schema ready with `gcal_*` columns)
2. **Recurrence Support** - Implement `recurrence_rule` parsing (iCalendar RRULE format)
3. **Attendees** - Manage event attendees with email invites
4. **Reminders** - Push notifications before events
5. **Argus AI Optimization** - AI-powered calendar optimization (time blocking, meeting scheduling)
6. **Drag-to-Reschedule** - Drag events to new times on the calendar grid
7. **Month/Day Views** - Additional calendar view modes
8. **Timezone Support** - Proper multi-timezone handling for travel
