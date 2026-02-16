# Phase 3: Calendar Module

**Goal**: Build the first full module for my-argus-app — a calendar view with bucket-aware events, using dummy data initially.

---

## 3.1 Module Structure

```
my-argus-app/frontend/src/modules/calendar/
├── api/
│   └── queries.js          # API calls for calendar data
├── components/
│   ├── CalendarTile.jsx    # Main calendar visualization
│   ├── EventCard.jsx       # Individual event display
│   ├── DayView.jsx         # Single day column
│   ├── WeekView.jsx        # Week grid
│   └── BucketFilter.jsx    # Filter by bucket
├── constants/
│   └── tileRegistry.js     # Tile type definitions
├── context/
│   └── CalendarContext.jsx # Shared state for calendar module
└── utils/
    └── dateUtils.js        # Date formatting helpers
```

---

## 3.2 Backend: Calendar Routes

### `backend/routes/calendar.py`:

```python
"""Calendar routes: Events CRUD and queries."""
from datetime import datetime, timedelta
from typing import Optional
from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel

from backend.dependencies import get_auth_token, get_db_connection
from backend.queries.exec import run_sql

router = APIRouter(prefix="/api/calendar", tags=["calendar"])


class EventCreate(BaseModel):
    title: str
    start_time: datetime
    end_time: datetime
    bucket_id: Optional[str] = None
    description: Optional[str] = None
    location: Optional[str] = None
    is_all_day: bool = False


class EventUpdate(BaseModel):
    title: Optional[str] = None
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    bucket_id: Optional[str] = None
    description: Optional[str] = None


@router.get("/events")
async def get_events(
    start: datetime = Query(..., description="Start of date range"),
    end: datetime = Query(..., description="End of date range"),
    bucket_id: Optional[str] = Query(None, description="Filter by bucket"),
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Get calendar events within a date range.
    Optionally filter by bucket.
    """
    query = """
        SELECT 
            e.id,
            e.title,
            e.description,
            e.location,
            e.start_time,
            e.end_time,
            e.is_all_day,
            e.bucket_id,
            e.status,
            b.name as bucket_name,
            b.color as bucket_color,
            b.icon as bucket_icon
        FROM my_argus.calendar_events e
        LEFT JOIN my_argus.buckets b ON e.bucket_id = b.id
        WHERE e.start_time >= :start
          AND e.end_time <= :end
          AND e.status != 'cancelled'
    """
    
    params = {"start": start, "end": end}
    
    if bucket_id:
        query += " AND e.bucket_id = :bucket_id"
        params["bucket_id"] = bucket_id
    
    query += " ORDER BY e.start_time"
    
    return await run_sql(conn, query, params)


@router.get("/events/today")
async def get_today_events(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Get all events for today."""
    today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    today_end = today_start + timedelta(days=1)
    
    return await get_events(
        start=today_start,
        end=today_end,
        bucket_id=None,
        auth=auth,
        conn=conn
    )


@router.get("/events/week")
async def get_week_events(
    week_offset: int = Query(0, description="0 = this week, 1 = next week, -1 = last week"),
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Get all events for a week."""
    today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
    # Monday of current week
    monday = today - timedelta(days=today.weekday())
    # Apply offset
    monday += timedelta(weeks=week_offset)
    sunday = monday + timedelta(days=7)
    
    return await get_events(
        start=monday,
        end=sunday,
        bucket_id=None,
        auth=auth,
        conn=conn
    )


@router.post("/events")
async def create_event(
    event: EventCreate,
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Create a new calendar event."""
    import uuid
    event_id = str(uuid.uuid4())
    
    query = """
        INSERT INTO my_argus.calendar_events 
        (id, title, description, location, start_time, end_time, is_all_day, bucket_id, status)
        VALUES (:id, :title, :description, :location, :start_time, :end_time, :is_all_day, :bucket_id, 'confirmed')
    """
    
    await run_sql(conn, query, {
        "id": event_id,
        "title": event.title,
        "description": event.description,
        "location": event.location,
        "start_time": event.start_time,
        "end_time": event.end_time,
        "is_all_day": event.is_all_day,
        "bucket_id": event.bucket_id
    })
    
    return {"id": event_id, "status": "created"}


@router.put("/events/{event_id}")
async def update_event(
    event_id: str,
    event: EventUpdate,
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Update an existing calendar event."""
    # Build dynamic update query
    updates = []
    params = {"id": event_id}
    
    if event.title is not None:
        updates.append("title = :title")
        params["title"] = event.title
    if event.start_time is not None:
        updates.append("start_time = :start_time")
        params["start_time"] = event.start_time
    if event.end_time is not None:
        updates.append("end_time = :end_time")
        params["end_time"] = event.end_time
    if event.bucket_id is not None:
        updates.append("bucket_id = :bucket_id")
        updates.append("is_bucket_manual = TRUE")
        params["bucket_id"] = event.bucket_id
    if event.description is not None:
        updates.append("description = :description")
        params["description"] = event.description
    
    if not updates:
        return {"status": "no_changes"}
    
    updates.append("updated_at = current_timestamp()")
    
    query = f"""
        UPDATE my_argus.calendar_events
        SET {', '.join(updates)}
        WHERE id = :id
    """
    
    await run_sql(conn, query, params)
    return {"id": event_id, "status": "updated"}


@router.delete("/events/{event_id}")
async def delete_event(
    event_id: str,
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Soft-delete a calendar event."""
    query = """
        UPDATE my_argus.calendar_events
        SET status = 'cancelled', updated_at = current_timestamp()
        WHERE id = :id
    """
    await run_sql(conn, query, {"id": event_id})
    return {"id": event_id, "status": "deleted"}
```

Add to `app.py`:

```python
from backend.routes.calendar import router as calendar_router
app.include_router(calendar_router)
```

---

## 3.3 Seed Dummy Data

### `sql/seed/dummy_calendar_events.sql`:

```sql
-- Seed dummy calendar events for testing
-- Run this to populate test data

-- Clear existing test data
DELETE FROM my_argus.calendar_events WHERE sync_source = 'seed';

-- Insert dummy events for the current week
INSERT INTO my_argus.calendar_events (id, title, description, start_time, end_time, bucket_id, status, sync_source)
VALUES
    -- Work events
    (uuid(), 'Team Standup', 'Daily sync with the data team', 
     date_trunc('day', current_timestamp()) + interval '9 hours',
     date_trunc('day', current_timestamp()) + interval '9 hours 30 minutes',
     'work', 'confirmed', 'seed'),
    
    (uuid(), 'Sprint Planning', 'Q1 sprint planning session', 
     date_trunc('day', current_timestamp()) + interval '14 hours',
     date_trunc('day', current_timestamp()) + interval '15 hours 30 minutes',
     'work', 'confirmed', 'seed'),
    
    (uuid(), '1:1 with Manager', 'Weekly check-in', 
     date_trunc('day', current_timestamp()) + interval '1 day 10 hours',
     date_trunc('day', current_timestamp()) + interval '1 day 10 hours 30 minutes',
     'work', 'confirmed', 'seed'),

    -- Teaching events
    (uuid(), 'CS109 Lecture', 'Introduction to Probability', 
     date_trunc('day', current_timestamp()) + interval '1 day 13 hours',
     date_trunc('day', current_timestamp()) + interval '1 day 14 hours 30 minutes',
     'teaching', 'confirmed', 'seed'),
    
    (uuid(), 'Office Hours', 'Student drop-in hours', 
     date_trunc('day', current_timestamp()) + interval '2 days 15 hours',
     date_trunc('day', current_timestamp()) + interval '2 days 17 hours',
     'teaching', 'confirmed', 'seed'),
    
    (uuid(), 'Grading Session', 'Grade Problem Set 3', 
     date_trunc('day', current_timestamp()) + interval '3 days 19 hours',
     date_trunc('day', current_timestamp()) + interval '3 days 21 hours',
     'teaching', 'confirmed', 'seed'),

    -- Fitness events
    (uuid(), 'Morning Run', '5K around the Charles', 
     date_trunc('day', current_timestamp()) + interval '6 hours 30 minutes',
     date_trunc('day', current_timestamp()) + interval '7 hours 15 minutes',
     'fitness', 'confirmed', 'seed'),
    
    (uuid(), 'Climbing Session', 'Brooklyn Boulders', 
     date_trunc('day', current_timestamp()) + interval '2 days 18 hours',
     date_trunc('day', current_timestamp()) + interval '2 days 20 hours',
     'fitness', 'confirmed', 'seed'),
    
    (uuid(), 'Yoga Class', 'Vinyasa flow', 
     date_trunc('day', current_timestamp()) + interval '4 days 7 hours',
     date_trunc('day', current_timestamp()) + interval '4 days 8 hours',
     'fitness', 'confirmed', 'seed'),

    -- Personal events
    (uuid(), 'Dinner with Sherry', 'Thai restaurant in Central', 
     date_trunc('day', current_timestamp()) + interval '1 day 19 hours',
     date_trunc('day', current_timestamp()) + interval '1 day 21 hours',
     'personal', 'confirmed', 'seed'),
    
    (uuid(), 'Dentist Appointment', 'Annual checkup', 
     date_trunc('day', current_timestamp()) + interval '3 days 11 hours',
     date_trunc('day', current_timestamp()) + interval '3 days 12 hours',
     'personal', 'confirmed', 'seed'),

    -- Tutor events
    (uuid(), 'House Meeting', 'Weekly house council', 
     date_trunc('day', current_timestamp()) + interval '2 days 21 hours',
     date_trunc('day', current_timestamp()) + interval '2 days 22 hours',
     'tutor', 'confirmed', 'seed'),
    
    (uuid(), 'Study Break Planning', 'Plan end-of-semester study break', 
     date_trunc('day', current_timestamp()) + interval '4 days 16 hours',
     date_trunc('day', current_timestamp()) + interval '4 days 17 hours',
     'tutor', 'confirmed', 'seed'),

    -- Unclassified event (no bucket)
    (uuid(), 'Mystery Meeting', 'TBD - need to classify', 
     date_trunc('day', current_timestamp()) + interval '3 days 14 hours',
     date_trunc('day', current_timestamp()) + interval '3 days 15 hours',
     NULL, 'confirmed', 'seed');
```

---

## 3.4 Frontend: Calendar Components

### `frontend/src/modules/calendar/api/queries.js`:

```javascript
import api from '@/services/api';

export const calendarApi = {
  // Get events for a date range
  getEvents: (start, end, bucketId = null) => {
    const params = new URLSearchParams({
      start: start.toISOString(),
      end: end.toISOString(),
    });
    if (bucketId) params.append('bucket_id', bucketId);
    return api.get(`/calendar/events?${params}`);
  },

  // Get today's events
  getToday: () => api.get('/calendar/events/today'),

  // Get week events
  getWeek: (weekOffset = 0) => api.get(`/calendar/events/week?week_offset=${weekOffset}`),

  // Create event
  createEvent: (event) => api.post('/calendar/events', event),

  // Update event
  updateEvent: (eventId, updates) => api.put(`/calendar/events/${eventId}`, updates),

  // Delete event
  deleteEvent: (eventId) => api.delete(`/calendar/events/${eventId}`),

  // Get buckets for filtering
  getBuckets: () => api.get('/setup/buckets'),
};
```

### `frontend/src/modules/calendar/components/EventCard.jsx`:

```jsx
import React from 'react';
import clsx from 'clsx';

const EventCard = ({ event, compact = false, onClick }) => {
  const formatTime = (dateStr) => {
    const date = new Date(dateStr);
    return date.toLocaleTimeString('en-US', { 
      hour: 'numeric', 
      minute: '2-digit',
      hour12: true 
    });
  };

  const duration = () => {
    const start = new Date(event.start_time);
    const end = new Date(event.end_time);
    const mins = (end - start) / 60000;
    if (mins < 60) return `${mins}m`;
    const hrs = Math.floor(mins / 60);
    const remainMins = mins % 60;
    return remainMins ? `${hrs}h ${remainMins}m` : `${hrs}h`;
  };

  return (
    <div 
      className={clsx(
        'event-card',
        compact && 'event-card-compact',
        !event.bucket_id && 'event-unclassified'
      )}
      style={{ 
        '--event-color': event.bucket_color || '#94a3b8',
        borderLeftColor: event.bucket_color || '#94a3b8'
      }}
      onClick={() => onClick?.(event)}
    >
      <div className="event-time">
        {event.is_all_day ? (
          <span className="badge bg-light text-dark">All Day</span>
        ) : (
          <>
            <span>{formatTime(event.start_time)}</span>
            {!compact && <span className="text-muted mx-1">·</span>}
            {!compact && <span className="text-muted">{duration()}</span>}
          </>
        )}
      </div>
      
      <div className="event-title">{event.title}</div>
      
      {!compact && event.location && (
        <div className="event-location">
          <i className="bi bi-geo-alt-fill me-1"></i>
          {event.location}
        </div>
      )}
      
      {event.bucket_name && (
        <div className="event-bucket">
          <span 
            className="bucket-dot" 
            style={{ backgroundColor: event.bucket_color }}
          ></span>
          <span>{event.bucket_name}</span>
        </div>
      )}
      
      {!event.bucket_id && (
        <div className="event-unclassified-badge">
          <i className="bi bi-question-circle me-1"></i>
          Needs classification
        </div>
      )}
    </div>
  );
};

export default EventCard;
```

### `frontend/src/modules/calendar/components/CalendarTile.jsx`:

```jsx
import React, { useState, useEffect } from 'react';
import TileWrapper from '@/components/layout/TileWrapper';
import EventCard from './EventCard';
import BucketFilter from './BucketFilter';
import { calendarApi } from '../api/queries';

const CalendarTile = ({ id, title, isEditMode, onRemove, onTitleChange }) => {
  const [events, setEvents] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [weekOffset, setWeekOffset] = useState(0);
  const [selectedBucket, setSelectedBucket] = useState(null);
  const [buckets, setBuckets] = useState([]);

  // Fetch buckets on mount
  useEffect(() => {
    calendarApi.getBuckets()
      .then(setBuckets)
      .catch(console.error);
  }, []);

  // Fetch events when week or filter changes
  useEffect(() => {
    setLoading(true);
    setError(null);
    
    calendarApi.getWeek(weekOffset)
      .then(data => {
        // Filter by bucket if selected
        const filtered = selectedBucket 
          ? data.filter(e => e.bucket_id === selectedBucket)
          : data;
        setEvents(filtered);
      })
      .catch(err => setError(err.message))
      .finally(() => setLoading(false));
  }, [weekOffset, selectedBucket]);

  // Group events by day
  const groupByDay = (events) => {
    const groups = {};
    events.forEach(event => {
      const day = new Date(event.start_time).toDateString();
      if (!groups[day]) groups[day] = [];
      groups[day].push(event);
    });
    return groups;
  };

  const dayGroups = groupByDay(events);

  const formatDayHeader = (dateStr) => {
    const date = new Date(dateStr);
    const today = new Date();
    const isToday = date.toDateString() === today.toDateString();
    
    return (
      <div className={clsx('day-header', isToday && 'day-header-today')}>
        <span className="day-name">{date.toLocaleDateString('en-US', { weekday: 'short' })}</span>
        <span className="day-date">{date.getDate()}</span>
      </div>
    );
  };

  const headerControls = (
    <div className="d-flex align-items-center gap-2">
      <button 
        className="btn btn-sm btn-icon-border"
        onClick={() => setWeekOffset(w => w - 1)}
        title="Previous week"
      >
        <i className="bi bi-chevron-left"></i>
      </button>
      <button 
        className="btn btn-sm btn-outline-secondary px-2"
        onClick={() => setWeekOffset(0)}
        style={{ fontSize: '0.75rem' }}
      >
        Today
      </button>
      <button 
        className="btn btn-sm btn-icon-border"
        onClick={() => setWeekOffset(w => w + 1)}
        title="Next week"
      >
        <i className="bi bi-chevron-right"></i>
      </button>
    </div>
  );

  return (
    <TileWrapper
      id={id}
      title={title}
      icon="bi-calendar3"
      accent="blue"
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      headerControls={headerControls}
    >
      <div className="calendar-tile-content">
        {/* Bucket Filter */}
        <BucketFilter 
          buckets={buckets}
          selected={selectedBucket}
          onSelect={setSelectedBucket}
        />
        
        {/* Events */}
        <div className="calendar-events-container">
          {loading ? (
            <div className="text-center py-4">
              <div className="spinner-border spinner-border-sm text-muted"></div>
            </div>
          ) : error ? (
            <div className="alert alert-danger m-3">{error}</div>
          ) : events.length === 0 ? (
            <div className="text-center py-4 text-muted">
              <i className="bi bi-calendar-x" style={{ fontSize: '24px' }}></i>
              <p className="mt-2 mb-0">No events this week</p>
            </div>
          ) : (
            <div className="calendar-days">
              {Object.entries(dayGroups).map(([day, dayEvents]) => (
                <div key={day} className="calendar-day">
                  {formatDayHeader(day)}
                  <div className="calendar-day-events">
                    {dayEvents.map(event => (
                      <EventCard 
                        key={event.id} 
                        event={event}
                        onClick={(e) => console.log('Event clicked:', e)}
                      />
                    ))}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </TileWrapper>
  );
};

export default CalendarTile;
```

### `frontend/src/modules/calendar/components/BucketFilter.jsx`:

```jsx
import React from 'react';
import clsx from 'clsx';

const BucketFilter = ({ buckets, selected, onSelect }) => {
  return (
    <div className="bucket-filter">
      <button
        className={clsx('bucket-filter-btn', !selected && 'active')}
        onClick={() => onSelect(null)}
      >
        All
      </button>
      {buckets.map(bucket => (
        <button
          key={bucket.id}
          className={clsx('bucket-filter-btn', selected === bucket.id && 'active')}
          onClick={() => onSelect(bucket.id)}
          style={{ '--bucket-color': bucket.color }}
        >
          <span 
            className="bucket-dot" 
            style={{ backgroundColor: bucket.color }}
          ></span>
          {bucket.name}
        </button>
      ))}
    </div>
  );
};

export default BucketFilter;
```

---

## 3.5 Calendar Page

### `frontend/src/pages/CalendarPage.jsx`:

```jsx
import React, { useState, useCallback } from 'react';
import { useOutletContext } from 'react-router-dom';
import GridContainer from '@/components/layout/GridContainer';
import CalendarTile from '@/modules/calendar/components/CalendarTile';

const initialLayouts = {
  lg: [
    { i: 'calendar_main', x: 0, y: 0, w: 8, h: 16 },
    { i: 'today_summary', x: 8, y: 0, w: 4, h: 8 },
    { i: 'upcoming', x: 8, y: 8, w: 4, h: 8 },
  ],
  md: [
    { i: 'calendar_main', x: 0, y: 0, w: 10, h: 14 },
    { i: 'today_summary', x: 0, y: 14, w: 5, h: 8 },
    { i: 'upcoming', x: 5, y: 14, w: 5, h: 8 },
  ],
};

const CalendarPage = () => {
  const { isEditMode } = useOutletContext();
  const [layouts, setLayouts] = useState(initialLayouts);

  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    setLayouts(allLayouts);
    localStorage.setItem('my_argus_layout_calendar', JSON.stringify(allLayouts));
  }, []);

  return (
    <GridContainer
      layoutId="calendar"
      layouts={layouts}
      isEditMode={isEditMode}
      onLayoutChange={handleLayoutChange}
    >
      <div key="calendar_main">
        <CalendarTile
          id="calendar_main"
          title="Week View"
          isEditMode={isEditMode}
        />
      </div>
      
      {/* Placeholder tiles - will be built out */}
      <div key="today_summary">
        <div className="tile-card h-100">
          <div className="tile-header">
            <span className="tile-title">
              <i className="bi bi-sun me-2"></i>
              Today
            </span>
          </div>
          <div className="tile-content p-3 text-muted text-center">
            <p>Today's summary tile</p>
            <small>Coming in Phase 3b</small>
          </div>
        </div>
      </div>
      
      <div key="upcoming">
        <div className="tile-card h-100">
          <div className="tile-header">
            <span className="tile-title">
              <i className="bi bi-clock me-2"></i>
              Upcoming
            </span>
          </div>
          <div className="tile-content p-3 text-muted text-center">
            <p>Next 24 hours</p>
            <small>Coming in Phase 3b</small>
          </div>
        </div>
      </div>
    </GridContainer>
  );
};

export default CalendarPage;
```

---

## 3.6 CSS Additions for Calendar Module

Add to `frontend/src/index.css`:

```css
/* ==========================================================================
   5. CALENDAR MODULE
   ========================================================================== */

/* Bucket Filter Bar */
.bucket-filter {
  display: flex;
  gap: 6px;
  padding: 8px 12px;
  border-bottom: 1px solid var(--line);
  background: #fafafa;
  flex-wrap: wrap;
}

.bucket-filter-btn {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  padding: 4px 10px;
  border: 1px solid var(--line);
  border-radius: 999px;
  background: white;
  font-size: 0.75rem;
  color: #6c757d;
  cursor: pointer;
  transition: all 0.15s;
}

.bucket-filter-btn:hover {
  border-color: var(--bucket-color, var(--argus-purple));
  color: var(--bucket-color, var(--argus-purple));
}

.bucket-filter-btn.active {
  background: color-mix(in srgb, var(--bucket-color, var(--argus-purple)) 15%, white);
  border-color: var(--bucket-color, var(--argus-purple));
  color: var(--ink);
}

/* Calendar Events Container */
.calendar-events-container {
  flex: 1;
  overflow-y: auto;
  padding: 12px;
}

.calendar-days {
  display: flex;
  flex-direction: column;
  gap: 16px;
}

.calendar-day {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.day-header {
  display: flex;
  align-items: center;
  gap: 8px;
  padding-bottom: 4px;
  border-bottom: 1px solid var(--line);
}

.day-header-today {
  border-bottom-color: var(--argus-purple);
}

.day-header .day-name {
  font-size: 0.8rem;
  font-weight: 600;
  color: #6c757d;
  text-transform: uppercase;
}

.day-header-today .day-name {
  color: var(--argus-purple);
}

.day-header .day-date {
  font-size: 1.1rem;
  font-weight: 700;
  color: var(--ink);
}

.day-header-today .day-date {
  background: var(--argus-purple);
  color: white;
  width: 28px;
  height: 28px;
  border-radius: 50%;
  display: flex;
  align-items: center;
  justify-content: center;
}

/* Event Card */
.event-card {
  padding: 8px 12px;
  border-radius: 6px;
  border-left: 3px solid var(--event-color);
  background: white;
  box-shadow: 0 1px 3px rgba(0,0,0,0.06);
  cursor: pointer;
  transition: all 0.15s;
}

.event-card:hover {
  box-shadow: 0 2px 6px rgba(0,0,0,0.1);
  transform: translateX(2px);
}

.event-card-compact {
  padding: 4px 8px;
}

.event-unclassified {
  border-left-color: #94a3b8;
  background: #fafafa;
}

.event-time {
  font-size: 0.75rem;
  color: #6c757d;
  margin-bottom: 2px;
}

.event-title {
  font-weight: 500;
  font-size: 0.85rem;
  color: var(--ink);
}

.event-location {
  font-size: 0.75rem;
  color: #6c757d;
  margin-top: 2px;
}

.event-bucket {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-size: 0.7rem;
  color: #6c757d;
  margin-top: 4px;
}

.event-unclassified-badge {
  font-size: 0.7rem;
  color: #f59e0b;
  margin-top: 4px;
}
```

---

## 3.7 Update App Routes

### `frontend/src/App.jsx`:

```jsx
import React from 'react';
import { BrowserRouter, Routes, Route } from 'react-router-dom';
import DashboardLayout from './layouts/DashboardLayout';
import HomePage from './pages/HomePage';
import CalendarPage from './pages/CalendarPage';

function App() {
  return (
    <BrowserRouter>
      <Routes>
        <Route path="/" element={<DashboardLayout />}>
          <Route index element={<HomePage />} />
          <Route path="calendar" element={<CalendarPage />} />
        </Route>
      </Routes>
    </BrowserRouter>
  );
}

export default App;
```

Update tabs in `DashboardLayout.jsx`:

```jsx
<div className="tabs">
  <Link to="/" className={`tab ${location.pathname === '/' ? 'active' : ''}`}>
    Home
  </Link>
  <Link to="/calendar" className={`tab ${location.pathname === '/calendar' ? 'active' : ''}`}>
    Calendar
  </Link>
</div>
```

---

## 3.8 Phase 3 Checklist

- [ ] Backend `/api/calendar/events` endpoint returns events
- [ ] Backend `/api/calendar/events/week` returns current week
- [ ] Dummy data seeded in Databricks
- [ ] CalendarTile renders events with bucket colors
- [ ] BucketFilter filters events by bucket
- [ ] Week navigation (prev/next) works
- [ ] Events without buckets show "Needs classification"
- [ ] Calendar page accessible via `/calendar` route
- [ ] CSS additions integrated (~50 additional lines)

---

## Next: [Phase 4: Google Calendar Integration](./04-phase-4-google-calendar-integration.md)
