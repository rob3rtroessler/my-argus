# Argus Runs & Decisions

## Overview

The Argus AI system optimizes tasks, events, and messages through a multi-step flow:
1. **Session Tracking** - Frontend tracks user changes and flags items for optimization
2. **Run Creation** - Context is assembled and sent to the backend
3. **AI Execution** - Claude analyzes context and generates decisions
4. **Decision Review** - User accepts, rejects, or modifies each decision
5. **Decision Application** - Accepted decisions are applied to entities

---

## Architecture

### Database Tables

```
runs (1)
  │
  └── responses (1)
        │
        └── decisions (many)
```

### Backend Files

```
backend/
├── routes/
│   ├── argus.py            # Run/decision API endpoints
│   └── decisions.py        # Decision reasoning (mock, unused)
├── services/
│   └── argus_service.py    # Claude AI integration
└── queries/
    └── argus.py            # SQL query builders
```

### Frontend Files

```
frontend/src/
├── context/
│   └── SessionContext.jsx       # Session tracking & context assembly
├── components/
│   └── ArgusSessionModal.jsx    # "Go Argus" trigger and streaming UI
├── pages/
│   └── DecisionsPage.jsx        # View/action decisions
└── services/
    └── api.js                   # argusApi client
```

---

## Database Schema

### Runs Table

Tracks each AI optimization request.

```sql
CREATE TABLE runs (
    run_id              TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    -- Status lifecycle
    status              TEXT DEFAULT 'active',  -- active, processing, completed, failed
    
    -- Timing
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    
    -- Context (full JSON sent to AI)
    input_context       JSONB,
    
    -- Counts
    task_count          INTEGER DEFAULT 0,
    event_count         INTEGER DEFAULT 0,
    message_count       INTEGER DEFAULT 0,
    optimization_count  INTEGER DEFAULT 0,
    
    -- AI metadata
    ai_model            TEXT,                    -- e.g., "claude-sonnet-4-5-20250929"
    prompt_tokens       INTEGER,
    completion_tokens   INTEGER,
    total_tokens        INTEGER,
    estimated_cost_usd  DECIMAL(10, 6),
    ai_response_time_ms INTEGER,
    
    -- Error handling
    error_message       TEXT,
    
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW()
);
```

### Responses Table

Stores the raw AI output for each run.

```sql
CREATE TABLE responses (
    response_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    user_id             BIGINT NOT NULL,
    
    -- Raw response
    raw_response        JSONB,
    
    -- Extracted summary
    session_summary     TEXT,
    warnings            TEXT[],
    decision_count      INTEGER DEFAULT 0,
    
    -- Timing
    received_at         TIMESTAMP,
    parsed_at           TIMESTAMP,
    
    created_at          TIMESTAMP DEFAULT NOW()
);
```

### Decisions Table

Individual AI recommendations that can be actioned.

```sql
CREATE TABLE decisions (
    decision_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    response_id         TEXT NOT NULL REFERENCES responses(response_id),
    user_id             BIGINT NOT NULL,
    
    -- Decision details
    action              TEXT NOT NULL,           -- optimize, create, archive
    entity_type         TEXT NOT NULL,           -- task, event, message, note, sphere, scope
    entity_id           TEXT,                    -- null for create actions
    scope_id            TEXT,
    
    -- AI reasoning
    certainty           DECIMAL(3, 2),           -- 0.00-1.00
    reasoning_summary   TEXT,
    
    -- Proposed entity (full JSON)
    proposed_entity     JSONB,
    
    -- Changes (array of field/from/to)
    changes             JSONB,
    
    -- User response
    user_action         TEXT DEFAULT 'pending',  -- pending, accepted, rejected, modified
    user_modified_entity JSONB,
    user_feedback       TEXT,
    actioned_at         TIMESTAMP,
    
    -- Applied tracking
    applied             BOOLEAN DEFAULT false,
    applied_at          TIMESTAMP,
    
    created_at          TIMESTAMP DEFAULT NOW()
);
```

---

## API Endpoints

### Runs

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/argus/runs` | Create new run (saves context) |
| POST | `/api/argus/runs/{id}/execute` | Execute AI (non-streaming) |
| POST | `/api/argus/runs/{id}/stream` | Execute AI with SSE streaming |
| GET | `/api/argus/runs` | List recent runs |
| GET | `/api/argus/runs/{id}` | Get run with decisions |

### Decisions

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/argus/decisions` | Get all decisions (pending/accepted/rejected) |
| GET | `/api/argus/decisions/pending` | Get pending decisions only |
| POST | `/api/argus/decisions/{id}/action` | Accept/reject/modify decision |

---

## Complete Flow

### 1. Session Tracking (Frontend)

The `SessionContext` tracks all user activity:

```javascript
// Track a change
trackChange({
  entityType: 'task',
  entityId: 'task_123',
  action: 'update',
  before: { priority: 'medium' },
  after: { priority: 'high' },
  scopeId: 'scp_wedding'
});

// Flag for AI optimization
flagForOptimization('task', 'task_123', 'scp_wedding');
```

Session state includes:
- `changeLog`: All changes made
- `optimizationQueue`: Items flagged for AI (tasks, events, messages)
- `touchedScopeIds`: Scopes that have activity

### 2. Context Assembly

When "Go Argus" is triggered, full context is assembled:

```javascript
const fullContext = assembleFullContext(scopes, spheres, tasks, events, messages);

// Returns:
{
  session: {
    id: "uuid",
    timestamp: "2026-02-01T15:00:00Z",
    user_timezone: "America/New_York"
  },
  
  // Full data for each touched scope
  scopes: [{
    scope_id: "scp_wedding",
    scope_name: "Wedding Planning",
    sphere_id: "sph_personal",
    
    // ALL tasks in this scope (not just changed ones)
    all_tasks: [
      { 
        id: "task_123", 
        title: "Book venue",
        _flagged_for_optimization: true,  // Marked for AI
        _changed_this_session: true
      },
      // ... all other tasks in scope
    ],
    
    all_events: [...],
    all_messages: [...],
    session_changes: [...]
  }],
  
  // Items explicitly flagged
  optimization_queue: {
    task_ids: ["task_123"],
    event_ids: [],
    message_ids: []
  },
  
  change_log: [...]
}
```

### 3. Run Creation

```javascript
// Frontend
const runResult = await argusApi.createRun(fullContext);
// Returns: { run_id, status: "created" }
```

```python
# Backend - argus.py
@router.post("/runs")
async def create_run(request: CreateRunRequest, ...):
    run_id = str(uuid.uuid4())
    
    # Save context to database
    await run_sql(conn, """
        INSERT INTO runs (run_id, user_id, status, input_context, ...)
        VALUES (...)
    """)
    
    return {"run_id": run_id, "status": "created"}
```

### 4. AI Execution with Streaming

```javascript
// Frontend - ArgusSessionModal.jsx
const eventSource = new EventSource(`/api/argus/runs/${runId}/stream`);

eventSource.addEventListener('thinking', (e) => {
  // Show AI thinking in real-time
  setThinkingContent(prev => prev + JSON.parse(e.data).content);
});

eventSource.addEventListener('complete', (e) => {
  const result = JSON.parse(e.data);
  setDecisions(result.decisions);
});
```

```python
# Backend - argus.py
@router.post("/runs/{run_id}/stream")
async def stream_optimization(run_id, request, ...):
    async def event_generator():
        async for event in argus_service.optimize_stream(request.context):
            if event["type"] == "thinking":
                yield f"event: thinking\ndata: {json.dumps(event)}\n\n"
            elif event["type"] == "complete":
                # Save response and decisions to DB
                await save_response_and_decisions(...)
                yield f"event: complete\ndata: {json.dumps(transformed_result)}\n\n"
    
    return StreamingResponse(event_generator(), media_type="text/event-stream")
```

### 5. Claude AI Service

```python
# argus_service.py
SYSTEM_PROMPT = """You are Argus, a personal productivity AI assistant...

## YOUR THREE JOBS
1. OPTIMIZE FLAGGED ITEMS - Adjust priority, energy, scheduling, etc.
2. RIPPLE EFFECT ANALYSIS - Find issues in non-flagged items
3. SUGGEST NEW TASKS - Identify missing tasks

## JSON RESPONSE FORMAT
{
  "decisions": [
    {
      "decision_id": "uuid",
      "action": "optimize" | "create" | "archive",
      "entity_type": "task" | "event" | "message",
      "entity_id": "existing_id_or_null",
      "scope_id": "scope_id",
      "certainty": 0.0-1.0,
      "reasoning_summary": "Brief explanation",
      "entity": { full entity object },
      "changes": [{ "field": "x", "from": "a", "to": "b" }]
    }
  ],
  "session_summary": "Overview",
  "warnings": [...]
}
"""

async def optimize_stream(context: Dict) -> AsyncGenerator:
    client = anthropic.Anthropic(api_key=settings.claude_api_key)
    
    with client.messages.stream(
        model="claude-sonnet-4-5-20250929",
        max_tokens=8000,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": context_json}]
    ) as stream:
        for text in stream.text_stream:
            # Parse <thinking> tags and yield thinking events
            # When complete, parse JSON and yield complete event
```

### 6. Decision Application

When a decision is accepted, the backend applies it:

```python
# argus.py - action_decision endpoint
@router.post("/decisions/{decision_id}/action")
async def action_decision(decision_id, request, ...):
    if request.action == 'accepted':
        decision = await fetch_decision(decision_id)
        entity_type = decision["entity_type"]
        action = decision["action"]
        
        if entity_type == 'task':
            if action == 'create':
                entity_id = await _create_task(conn, user_id, ...)
            elif action == 'optimize':
                await _update_task(conn, user_id, entity_id, ...)
            elif action == 'archive':
                await _archive_task(conn, user_id, entity_id)
        
        # ⚠️ EVENTS AND MESSAGES NOT IMPLEMENTED
        # elif entity_type == 'event':
        #     # TODO: Not implemented!
        # elif entity_type == 'message':
        #     # TODO: Not implemented!
    
    # Update decision record
    await update_decision_status(decision_id, request.action)
```

---

## ⚠️ Critical Gap: Event/Message Application

**The current implementation only applies decisions to TASKS.**

### What Works

| Entity Type | Create | Optimize | Archive |
|-------------|--------|----------|---------|
| Task | ✅ | ✅ | ✅ |
| Event | ❌ | ❌ | ❌ |
| Message | ❌ | ❌ | ❌ |

### What's Missing

1. **Event decisions** - AI can suggest event changes but cannot apply them
2. **Message decisions** - AI can suggest classifications but cannot apply them
3. **Entity history integration** - Applied decisions don't record in `entity_history`

### To Fix

Add event/message handlers to `action_decision`:

```python
# In argus.py - action_decision
if entity_type == 'event':
    if action == 'create':
        # Call event creation logic with history tracking
        entity_id = await _create_event_from_decision(...)
    elif action == 'optimize':
        # Call event update logic with history tracking
        await _update_event_from_decision(...)

if entity_type == 'message':
    if action == 'classify':
        # Call message classification with history tracking
        await _classify_message_from_decision(...)
```

---

## Decision Structure

### AI Output

```json
{
  "decision_id": "d_abc123",
  "action": "optimize",
  "entity_type": "task",
  "entity_id": "task_456",
  "scope_id": "scp_wedding",
  "certainty": 0.92,
  "reasoning_summary": "Venue booking has implicit deadline due to vendor availability. Elevating priority to urgent.",
  "entity": {
    "id": "task_456",
    "title": "Book wedding venue",
    "priority": "urgent",
    "due_date": "2026-02-15",
    "scheduled_start": "2026-02-01T09:00:00"
  },
  "changes": [
    { "field": "priority", "from": "medium", "to": "urgent" },
    { "field": "scheduled_start", "from": null, "to": "2026-02-01T09:00:00" }
  ]
}
```

### User Actions

| Action | Description | Effect |
|--------|-------------|--------|
| `pending` | Default state | Awaiting user review |
| `accepted` | User accepts | Decision is applied to entity |
| `rejected` | User rejects | Decision is discarded |
| `modified` | User modifies | User's version is applied |

---

## Task Reasoning History

When AI optimizes a task, a reasoning entry is appended:

```python
# In _update_task
new_entry = {
    "timestamp": datetime.utcnow().isoformat() + "Z",
    "input_type": "argus",
    "change_type": "optimize",
    "decision_id": source_decision_id,
    "run_id": source_run_id,
    "reasoning": ai_reasoning,
    "priority": "urgent",
    "scheduled_start": "2026-02-01T09:00:00",
    # ... other changed fields
}
current_history.append(new_entry)
updates["reasoning_history"] = json.dumps(current_history)
```

**Note**: Tasks use `reasoning_history` (JSONB array on the task row), while events/messages use `entity_history` (separate table). This inconsistency should be unified.

---

## Provenance Tracking

Entities created by AI decisions have provenance fields:

```sql
-- In tasks, events, messages tables
created_by_decision_id  TEXT,     -- Which decision created this
source                  TEXT,     -- 'argus_decision', 'manual', etc.
source_id               TEXT,     -- Decision ID or other source ID
```

---

## Frontend: DecisionsPage

### UI Layout

```
┌─────────────────────────────────────────────┬─────────────────────────────┐
│ DECISIONS                           (15)    │ RECENT RUNS          (10)   │
├─────────────────────────────────────────────┤                             │
│ [Pending] ┌─────────────────────────────┐   │ ○ All Decisions             │
│           │ [✓ optimize] [task]         │   │   100 total, 5 pending      │
│           │ "Book wedding venue"        │   │                             │
│           │ [Wedding Planning] [92%]    │   │ ● Run Feb 1 2:30 PM         │
│           │                    [✗] [✓]  │   │   "Optimized 3 tasks..."    │
│           │ ▼ Reasoning                 │   │   3 pending                 │
│           │   Priority: medium → urgent │   │                             │
│           │   Scheduled: null → 9:00 AM │   │ ○ Run Jan 31 4:15 PM        │
│           │ [Go to task →]              │   │   "Analyzed wedding..."     │
│           └─────────────────────────────┘   │   0 pending                 │
│                                             │                             │
│ [Accepted] ┌────────────────────────────┐   │ ▼ Run details...            │
│            │ [✓ create] [task]          │   │   Model: Claude Sonnet      │
│            │ "Send vendor deposits"     │   │   Tokens: 4,521             │
│            │ [Wedding] [88%] [Accepted] │   │   Cost: $0.0234             │
│            │ [Go to task →]             │   │   Time: 3.2s                │
│            └────────────────────────────┘   │                             │
└─────────────────────────────────────────────┴─────────────────────────────┘
```

### Decision Card States

```javascript
const getStatusStyle = (userAction) => {
  switch (userAction) {
    case 'accepted': return { bg: '#dcfce7', color: '#166534', label: 'Accepted' };
    case 'rejected': return { bg: '#fee2e2', color: '#991b1b', label: 'Rejected' };
    case 'modified': return { bg: '#dbeafe', color: '#1e40af', label: 'Modified' };
    default:         return { bg: '#fef3c7', color: '#92400e', label: 'Pending' };
  }
};
```

---

## Integration with Entity History

### Current State

- **Tasks**: Use `reasoning_history` JSONB column on task row
- **Events**: Use `entity_history` table (via `routes/events.py`)
- **Messages**: Use `entity_history` table (via `routes/messages.py`)

### Gap

When Argus applies a decision, it does NOT record in `entity_history`:

```python
# _update_task currently does this (reasoning_history on task):
new_entry = {..., "input_type": "argus", "decision_id": ...}
updates["reasoning_history"] = json.dumps(current_history)

# But it should ALSO do this (entity_history table):
await run_sql(conn, """
    INSERT INTO entity_history (
        user_id, entity_type, entity_id, change_type, field_name,
        old_value, new_value, change_source, decision_id, ...
    ) VALUES (
        ..., 'task', task_id, 'updated', 'priority',
        '"medium"', '"urgent"', 'ai', decision_id, ...
    )
""")
```

### Unified Approach

All AI-applied changes should:
1. Update the entity
2. Record in `entity_history` with `change_source = 'ai'` or `'decision'`
3. Link to the decision via `decision_id`

---

## Future Enhancements

1. **Event/Message Decision Application** - Implement handlers for non-task entities
2. **Unified History** - Move task reasoning to `entity_history` for consistency
3. **Decision Undo** - Allow reverting accepted decisions
4. **Decision Learning** - Use rejected decisions to improve AI suggestions
5. **Batch Actions** - Accept/reject multiple decisions at once
6. **Decision Diff View** - Side-by-side before/after comparison
7. **Confidence Thresholds** - Auto-apply high-certainty decisions
8. **Cross-Scope Analysis** - AI considers relationships between scopes
