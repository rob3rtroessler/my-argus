# Phase 4: Google Calendar Integration

**Goal**: Connect my-argus-app to Google Calendar via Databricks jobs, enabling automatic sync of real calendar events with bucket classification.

---

## 4.1 Architecture Overview

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Google         │     │   Databricks     │     │  my-argus-app   │
│  Calendar API   │────▶│   Workflow Job   │────▶│   Delta Table   │
└─────────────────┘     └──────────────────┘     └─────────────────┘
        │                        │                       │
        │                        │                       │
   OAuth2 via              Runs every 15min         Read by
   Service Account        Classifies into          Web App
                          buckets
```

### Data Flow

1. **Databricks Job** runs on schedule (every 15 minutes)
2. Job authenticates with Google Calendar API using service account
3. Fetches events for configured calendars
4. Classifies events into buckets (rule-based initially, ML later)
5. Upserts into `my_argus.calendar_events` Delta table
6. Web app reads from Delta table

---

## 4.2 Google Cloud Setup

### Step 1: Create Service Account

1. Go to [Google Cloud Console](https://console.cloud.google.com)
2. Create a new project or select existing
3. Enable **Google Calendar API**:
   - APIs & Services → Library → Search "Calendar" → Enable
4. Create Service Account:
   - APIs & Services → Credentials → Create Credentials → Service Account
   - Name: `my-argus-calendar-sync`
   - Grant no roles (we only need Calendar access)
5. Generate key:
   - Click the service account → Keys → Add Key → Create new key → JSON
   - Download the JSON file (this is your `service_account.json`)

### Step 2: Share Calendars with Service Account

1. Get the service account email (looks like `argus-calendar-sync@project-id.iam.gserviceaccount.com`)
2. For each Google Calendar you want to sync:
   - Open Google Calendar
   - Click the calendar's ⋮ menu → Settings and sharing
   - Under "Share with specific people", add the service account email
   - Permission: "See all event details"

### Step 3: Store Credentials in Databricks

Option A: **Databricks Secrets** (recommended)

```bash
# Using Databricks CLI
databricks secrets create-scope my-argus-app

# Store the entire JSON as a secret
databricks secrets put my-argus-app google_service_account --string-value "$(cat service_account.json)"
```

Option B: **Unity Catalog Volume** (for larger files)

```python
# Upload to a volume
# Files > Volumes > Create Volume > Upload service_account.json
```

---

## 4.3 Databricks Job: Calendar Sync

### `sql/jobs/google_calendar_sync.py`:

```python
# Databricks notebook source
"""
Google Calendar Sync Job
Runs every 15 minutes to sync calendar events into my-argus-app.
"""

# COMMAND ----------
# MAGIC %pip install google-api-python-client google-auth

# COMMAND ----------

import json
from datetime import datetime, timedelta
from google.oauth2 import service_account
from googleapiclient.discovery import build
from pyspark.sql import functions as F
from pyspark.sql.types import *

# COMMAND ----------

# Configuration
CALENDARS_TO_SYNC = [
    {"id": "primary", "name": "Main Calendar"},
    {"id": "work@example.com", "name": "Work Calendar"},
    # Add more calendars as needed
]

# How far back/forward to sync
SYNC_DAYS_BACK = 7
SYNC_DAYS_FORWARD = 30

# COMMAND ----------

def get_google_credentials():
    """Load Google service account credentials from Databricks secrets."""
    secret_json = dbutils.secrets.get(scope="my-argus-app", key="google_service_account")
    creds_dict = json.loads(secret_json)
    
    credentials = service_account.Credentials.from_service_account_info(
        creds_dict,
        scopes=['https://www.googleapis.com/auth/calendar.readonly']
    )
    return credentials

def get_calendar_service():
    """Build the Google Calendar API service."""
    credentials = get_google_credentials()
    return build('calendar', 'v3', credentials=credentials)

# COMMAND ----------

def fetch_events(service, calendar_id, time_min, time_max):
    """Fetch events from a single calendar."""
    events = []
    page_token = None
    
    while True:
        request = service.events().list(
            calendarId=calendar_id,
            timeMin=time_min.isoformat() + 'Z',
            timeMax=time_max.isoformat() + 'Z',
            maxResults=250,
            singleEvents=True,  # Expand recurring events
            orderBy='startTime',
            pageToken=page_token
        )
        result = request.execute()
        events.extend(result.get('items', []))
        
        page_token = result.get('nextPageToken')
        if not page_token:
            break
    
    return events

# COMMAND ----------

def classify_event(event, calendar_name):
    """
    Classify an event into a bucket based on rules.
    Returns (bucket_id, confidence).
    
    Rule-based initially; can be replaced with ML model later.
    """
    title = (event.get('summary', '') or '').lower()
    description = (event.get('description', '') or '').lower()
    location = (event.get('location', '') or '').lower()
    
    # Work patterns
    if any(word in title for word in ['standup', 'sprint', '1:1', 'meeting', 'sync', 'review']):
        return ('work', 0.8)
    if 'work' in calendar_name.lower():
        return ('work', 0.7)
    
    # Teaching patterns
    if any(word in title for word in ['lecture', 'class', 'cs109', 'office hours', 'grading', 'ta ']):
        return ('teaching', 0.9)
    if any(word in description for word in ['student', 'assignment', 'homework']):
        return ('teaching', 0.7)
    
    # Fitness patterns
    if any(word in title for word in ['gym', 'workout', 'run', 'yoga', 'climb', 'exercise', 'fitness']):
        return ('fitness', 0.9)
    if any(word in location for word in ['gym', 'fitness', 'boulder']):
        return ('fitness', 0.8)
    
    # Tutor patterns
    if any(word in title for word in ['house', 'resident', 'tutor', 'leverett']):
        return ('tutor', 0.85)
    
    # Personal (catch-all for personal calendar)
    if 'personal' in calendar_name.lower() or calendar_name == 'Main Calendar':
        # Check for work-like events first
        if any(word in title for word in ['dentist', 'doctor', 'dinner', 'lunch', 'birthday', 'party']):
            return ('personal', 0.7)
    
    # Unclassified
    return (None, 0.0)

# COMMAND ----------

def transform_event(event, calendar_id, calendar_name):
    """Transform a Google Calendar event into my-argus-app format."""
    
    # Handle all-day events vs timed events
    start = event.get('start', {})
    end = event.get('end', {})
    
    if 'date' in start:  # All-day event
        start_time = datetime.fromisoformat(start['date'])
        end_time = datetime.fromisoformat(end['date'])
        is_all_day = True
    else:  # Timed event
        start_time = datetime.fromisoformat(start['dateTime'].replace('Z', '+00:00'))
        end_time = datetime.fromisoformat(end['dateTime'].replace('Z', '+00:00'))
        is_all_day = False
    
    # Classify
    bucket_id, confidence = classify_event(event, calendar_name)
    
    return {
        'id': event['id'],
        'external_id': event['id'],
        'calendar_id': calendar_id,
        'title': event.get('summary', 'Untitled'),
        'description': event.get('description'),
        'location': event.get('location'),
        'start_time': start_time,
        'end_time': end_time,
        'is_all_day': is_all_day,
        'timezone': start.get('timeZone', 'America/New_York'),
        'recurrence_rule': ','.join(event.get('recurrence', [])) if event.get('recurrence') else None,
        'recurring_event_id': event.get('recurringEventId'),
        'bucket_id': bucket_id,
        'bucket_confidence': confidence,
        'is_bucket_manual': False,
        'status': event.get('status', 'confirmed'),
        'response_status': event.get('attendees', [{}])[0].get('responseStatus') if event.get('attendees') else None,
        'sync_source': 'google',
        'synced_at': datetime.utcnow(),
        'raw_data': json.dumps(event),
    }

# COMMAND ----------

def main():
    """Main sync function."""
    print(f"Starting Google Calendar sync at {datetime.utcnow()}")
    
    # Time range
    time_min = datetime.utcnow() - timedelta(days=SYNC_DAYS_BACK)
    time_max = datetime.utcnow() + timedelta(days=SYNC_DAYS_FORWARD)
    
    # Connect to Google
    service = get_calendar_service()
    
    # Fetch all events
    all_events = []
    for cal in CALENDARS_TO_SYNC:
        try:
            print(f"Fetching events from: {cal['name']}")
            events = fetch_events(service, cal['id'], time_min, time_max)
            print(f"  Found {len(events)} events")
            
            for event in events:
                transformed = transform_event(event, cal['id'], cal['name'])
                all_events.append(transformed)
        except Exception as e:
            print(f"  Error: {e}")
    
    print(f"Total events to sync: {len(all_events)}")
    
    if not all_events:
        print("No events to sync")
        return
    
    # Create DataFrame
    schema = StructType([
        StructField('id', StringType(), False),
        StructField('external_id', StringType(), True),
        StructField('calendar_id', StringType(), True),
        StructField('title', StringType(), False),
        StructField('description', StringType(), True),
        StructField('location', StringType(), True),
        StructField('start_time', TimestampType(), False),
        StructField('end_time', TimestampType(), False),
        StructField('is_all_day', BooleanType(), True),
        StructField('timezone', StringType(), True),
        StructField('recurrence_rule', StringType(), True),
        StructField('recurring_event_id', StringType(), True),
        StructField('bucket_id', StringType(), True),
        StructField('bucket_confidence', FloatType(), True),
        StructField('is_bucket_manual', BooleanType(), True),
        StructField('status', StringType(), True),
        StructField('response_status', StringType(), True),
        StructField('sync_source', StringType(), True),
        StructField('synced_at', TimestampType(), True),
        StructField('raw_data', StringType(), True),
    ])
    
    df = spark.createDataFrame(all_events, schema)
    
    # MERGE into Delta table
    # Preserves manual bucket assignments
    df.createOrReplaceTempView("new_events")
    
    spark.sql("""
        MERGE INTO my_argus.calendar_events AS target
        USING new_events AS source
        ON target.id = source.id
        
        WHEN MATCHED AND target.is_bucket_manual = FALSE THEN UPDATE SET
            title = source.title,
            description = source.description,
            location = source.location,
            start_time = source.start_time,
            end_time = source.end_time,
            is_all_day = source.is_all_day,
            bucket_id = source.bucket_id,
            bucket_confidence = source.bucket_confidence,
            status = source.status,
            synced_at = source.synced_at,
            raw_data = source.raw_data,
            updated_at = current_timestamp()
        
        WHEN MATCHED AND target.is_bucket_manual = TRUE THEN UPDATE SET
            title = source.title,
            description = source.description,
            location = source.location,
            start_time = source.start_time,
            end_time = source.end_time,
            is_all_day = source.is_all_day,
            status = source.status,
            synced_at = source.synced_at,
            raw_data = source.raw_data,
            updated_at = current_timestamp()
        
        WHEN NOT MATCHED THEN INSERT *
    """)
    
    print(f"Sync complete at {datetime.utcnow()}")

# COMMAND ----------

# Run main
main()
```

---

## 4.4 Create Databricks Workflow

### Using Databricks UI:

1. Go to **Workflows** → **Create Job**
2. Configure:
   - **Name**: `my-argus-calendar-sync`
   - **Task**: `sync_calendars`
   - **Type**: Notebook
   - **Source**: `sql/jobs/google_calendar_sync.py` (or uploaded notebook)
   - **Cluster**: Use a small job cluster (1 worker)
3. **Schedule**: 
   - Trigger type: Scheduled
   - Cron: `0 */15 * * * ?` (every 15 minutes)
4. **Alerts**: Configure email alerts for failures

### Using Databricks CLI:

```bash
databricks jobs create --json '{
  "name": "my-argus-calendar-sync",
  "tasks": [{
    "task_key": "sync_calendars",
    "notebook_task": {
      "notebook_path": "/Repos/my-argus-app/sql/jobs/google_calendar_sync"
    },
    "new_cluster": {
      "spark_version": "14.3.x-scala2.12",
      "node_type_id": "i3.xlarge",
      "num_workers": 0,
      "spark_conf": {
        "spark.databricks.cluster.profile": "singleNode"
      }
    }
  }],
  "schedule": {
    "quartz_cron_expression": "0 */15 * * * ?",
    "timezone_id": "America/New_York"
  }
}'
```

---

## 4.5 Backend: Manual Bucket Assignment

### Add to `backend/routes/calendar.py`:

```python
@router.put("/events/{event_id}/bucket")
async def assign_bucket(
    event_id: str,
    bucket_id: str = Query(..., description="Bucket to assign"),
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """
    Manually assign an event to a bucket.
    This marks the assignment as manual, preventing sync from overwriting.
    """
    query = """
        UPDATE my_argus.calendar_events
        SET 
            bucket_id = :bucket_id,
            is_bucket_manual = TRUE,
            updated_at = current_timestamp()
        WHERE id = :event_id
    """
    await run_sql(conn, query, {"event_id": event_id, "bucket_id": bucket_id})
    
    return {"event_id": event_id, "bucket_id": bucket_id, "status": "assigned"}


@router.get("/events/unclassified")
async def get_unclassified_events(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Get events that need bucket classification."""
    query = """
        SELECT 
            e.id,
            e.title,
            e.start_time,
            e.end_time,
            e.bucket_confidence
        FROM my_argus.calendar_events e
        WHERE e.bucket_id IS NULL
          AND e.status = 'confirmed'
          AND e.start_time >= current_timestamp() - interval '7 days'
        ORDER BY e.start_time
        LIMIT 20
    """
    return await run_sql(conn, query)


@router.get("/sync/status")
async def get_sync_status(
    auth: dict = Depends(get_auth_token),
    conn=Depends(get_db_connection)
):
    """Get the last sync timestamp and stats."""
    query = """
        SELECT 
            MAX(synced_at) as last_sync,
            COUNT(*) as total_events,
            COUNT(CASE WHEN bucket_id IS NULL THEN 1 END) as unclassified_count,
            COUNT(CASE WHEN is_bucket_manual THEN 1 END) as manual_count
        FROM my_argus.calendar_events
        WHERE sync_source = 'google'
    """
    result = await run_sql(conn, query)
    return result[0] if result else {"last_sync": None}
```

---

## 4.6 Frontend: Bucket Assignment UI

### Update `EventCard.jsx` to support bucket assignment:

```jsx
import React, { useState } from 'react';
import { Dropdown } from 'react-bootstrap';
import clsx from 'clsx';

const EventCard = ({ event, buckets, onAssignBucket, compact = false, onClick }) => {
  const [showDropdown, setShowDropdown] = useState(false);

  const handleBucketAssign = async (bucketId) => {
    await onAssignBucket?.(event.id, bucketId);
    setShowDropdown(false);
  };

  // ... existing code ...

  return (
    <div 
      className={clsx('event-card', /* ... */)}
      style={{ /* ... */ }}
    >
      {/* ... existing content ... */}
      
      {!event.bucket_id && onAssignBucket && (
        <Dropdown 
          show={showDropdown} 
          onToggle={setShowDropdown}
          className="mt-2"
        >
          <Dropdown.Toggle 
            variant="outline-warning" 
            size="sm"
            className="w-100"
          >
            <i className="bi bi-tag me-1"></i>
            Classify
          </Dropdown.Toggle>
          <Dropdown.Menu>
            {buckets?.map(bucket => (
              <Dropdown.Item 
                key={bucket.id}
                onClick={() => handleBucketAssign(bucket.id)}
              >
                <span 
                  className="bucket-dot me-2" 
                  style={{ backgroundColor: bucket.color }}
                ></span>
                {bucket.name}
              </Dropdown.Item>
            ))}
          </Dropdown.Menu>
        </Dropdown>
      )}
    </div>
  );
};
```

### Add Sync Status indicator to CalendarTile:

```jsx
// In CalendarTile.jsx
const [syncStatus, setSyncStatus] = useState(null);

useEffect(() => {
  calendarApi.getSyncStatus()
    .then(setSyncStatus)
    .catch(console.error);
}, []);

// In header badge area
{syncStatus && (
  <span 
    className="badge bg-light text-muted"
    title={`Last sync: ${new Date(syncStatus.last_sync).toLocaleString()}`}
  >
    <i className="bi bi-cloud-check me-1"></i>
    {syncStatus.unclassified_count > 0 && (
      <span className="text-warning ms-1">
        {syncStatus.unclassified_count} unclassified
      </span>
    )}
  </span>
)}
```

---

## 4.7 Testing Checklist

### Manual Testing:

1. **Service Account Setup**
   - [ ] Service account created in Google Cloud
   - [ ] Calendar API enabled
   - [ ] Calendars shared with service account email
   - [ ] Credentials stored in Databricks secrets

2. **Job Execution**
   - [ ] Run job manually from Workflows UI
   - [ ] Check job output for event counts
   - [ ] Verify events in `my_argus.calendar_events` table

3. **Web App Integration**
   - [ ] Calendar tile shows synced events
   - [ ] Events display correct bucket colors
   - [ ] Unclassified events show "Needs classification"
   - [ ] Manual bucket assignment works
   - [ ] Re-sync doesn't overwrite manual assignments

4. **Scheduled Sync**
   - [ ] Job runs on schedule (every 15 min)
   - [ ] New events appear after sync
   - [ ] Updated events reflect changes
   - [ ] Cancelled events are removed

### Verification Queries:

```sql
-- Check sync status
SELECT 
    DATE(synced_at) as sync_date,
    COUNT(*) as events_synced,
    COUNT(DISTINCT calendar_id) as calendars
FROM my_argus.calendar_events
WHERE sync_source = 'google'
GROUP BY 1
ORDER BY 1 DESC
LIMIT 7;

-- Check classification distribution
SELECT 
    bucket_id,
    COUNT(*) as count,
    AVG(bucket_confidence) as avg_confidence
FROM my_argus.calendar_events
WHERE sync_source = 'google'
GROUP BY 1;

-- Find events needing classification
SELECT id, title, start_time, bucket_confidence
FROM my_argus.calendar_events
WHERE bucket_id IS NULL
  AND status = 'confirmed'
  AND start_time >= current_date()
ORDER BY start_time
LIMIT 10;
```

---

## 4.8 Phase 4 Checklist

- [ ] Google Cloud project set up with Calendar API enabled
- [ ] Service account created and credentials stored in Databricks
- [ ] Calendars shared with service account
- [ ] Sync notebook created and tested
- [ ] Databricks Workflow job configured with schedule
- [ ] Events appear in web app from Google Calendar
- [ ] Bucket classification working (rule-based)
- [ ] Manual bucket assignment persists through syncs
- [ ] Sync status visible in UI

---

## Future Enhancements (Phase 5+)

### ML-Based Classification

Replace rule-based classification with a trained model:

```python
# Future: Load trained classifier
model = mlflow.sklearn.load_model("models:/my-argus-event-classifier/Production")

def classify_event_ml(event):
    features = extract_features(event)
    prediction = model.predict([features])[0]
    confidence = model.predict_proba([features]).max()
    return (prediction, confidence)
```

### Two-Way Sync

Enable creating events from my-argus-app that sync back to Google Calendar:

```python
def create_google_event(service, event_data):
    """Create event in Google Calendar."""
    return service.events().insert(
        calendarId='primary',
        body=event_data
    ).execute()
```

### Multiple Integrations

Expand beyond Google Calendar:
- Outlook Calendar (Microsoft Graph API)
- Apple Calendar (CalDAV)
- iCal subscriptions

---

## Congratulations!

You've completed the migration from a work-specific Databricks app to **my-argus-app: Your Personal Operating System for Life**.

### What You've Built:

1. **Clean Shell** — Rebranded, minimal CSS, modular architecture
2. **Databricks Plumbing** — Schema, health checks, connection management
3. **Calendar Module** — First functional module with bucket awareness
4. **Google Calendar Integration** — Automated sync with classification

### Next Steps:

- Build the **Buckets Management** module
- Build the **Goals & Priorities** module  
- Build the **Decisions** module (Yes/No interface)
- Add **Email Integration** (Gmail sync)
- Build **Mobile App** (React Native or Swift)
