# Argus Reasoning Pipeline

## Overview

The Argus reasoning pipeline is a sophisticated system that:
1. Assembles rich context from the user's session
2. Sends it to Claude AI for optimization
3. Stores the full context and AI output for traceability
4. Applies decisions while maintaining a complete reasoning history

This document traces the complete flow from user action to stored reasoning.

---

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        USER SESSION (Frontend)                               │
│                                                                              │
│  User makes changes → trackChange() → changeLog                             │
│  User flags item    → flagForOptimization() → optimizationQueue             │
│  Scope touched      → touchedScopeIds                                       │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    CONTEXT ASSEMBLY (SessionContext.jsx)                     │
│                                                                              │
│  assembleFullContext(scopes, spheres, tasks, events, messages)              │
│                                                                              │
│  Creates rich nested JSON with:                                              │
│  • Session metadata (id, timestamp, timezone)                               │
│  • User context (principles, constraints, style)                            │
│  • Full scope data (all tasks, events, messages in touched scopes)          │
│  • Optimization queue (explicitly flagged items)                            │
│  • Change log (what changed this session)                                   │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      RUN CREATION (Backend: argus.py)                        │
│                                                                              │
│  POST /api/argus/runs                                                        │
│  • Generates run_id (UUID)                                                   │
│  • Stores full context in runs.input_context (JSONB)                        │
│  • Extracts counts for analytics                                             │
│  • Returns run_id to frontend                                                │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                            runs table                              
                    ┌───────────────────────────┐
                    │ run_id (PK)               │
                    │ input_context (JSONB) ◄───┼── Full context stored here
                    │ status, timestamps        │
                    │ ai_model, tokens, cost    │
                    └───────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                    AI EXECUTION (Backend: argus_service.py)                  │
│                                                                              │
│  POST /api/argus/runs/{id}/stream                                            │
│                                                                              │
│  • Sends context to Claude (Sonnet 4.5)                                     │
│  • Streams <thinking> tags to frontend (Chain of Thought)                   │
│  • Parses JSON response with decisions                                       │
│  • Returns structured decisions                                              │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                   RESPONSE & DECISION STORAGE (Backend)                      │
│                                                                              │
│  responses table:                                                            │
│  • response_id, run_id, raw_response (full AI output)                       │
│  • session_summary, warnings, decision_count                                 │
│                                                                              │
│  decisions table:                                                            │
│  • decision_id, run_id, response_id                                          │
│  • action (optimize/create/archive)                                          │
│  • entity_type, entity_id, scope_id                                          │
│  • certainty, reasoning_summary                                              │
│  • proposed_entity (full JSON)                                               │
│  • changes [{field, from, to}]                                               │
│  • user_action (pending/accepted/rejected)                                   │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                         (user accepts decision)
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                 DECISION APPLICATION (Backend: argus.py)                     │
│                                                                              │
│  POST /api/argus/decisions/{id}/action                                       │
│                                                                              │
│  If entity_type == 'task':                                                   │
│    • _create_task() - creates new task with provenance                      │
│    • _update_task() - updates task AND appends to reasoning_history         │
│    • _archive_task() - sets status to cancelled                             │
│                                                                              │
│  ⚠️  Events and messages NOT YET IMPLEMENTED                                │
└─────────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                      REASONING HISTORY (On Entity)                           │
│                                                                              │
│  tasks.reasoning_history (JSONB array):                                      │
│  [{                                                                          │
│    timestamp: "2026-02-01T15:00:00Z",                                       │
│    input_type: "argus",           // Source: argus | manual                 │
│    change_type: "optimize",       // Type: init | update | optimize         │
│    decision_id: "d_abc123",       // ◄── Links to decisions table           │
│    run_id: "r_xyz789",            // ◄── Links to runs table (full context) │
│    reasoning: "Priority elevated because venue has limited availability...",│
│    priority: "urgent",            // ◄── Values AFTER this change           │
│    scheduled_start: "2026-02-01T09:00:00",                                  │
│    energy_level: "high",                                                     │
│    ...                                                                       │
│  }]                                                                          │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Data Structures

### 1. Full Context (sent to AI)

Assembled by `SessionContext.assembleFullContext()`:

```javascript
{
  // Session metadata
  session: {
    id: "uuid-session-id",
    timestamp: "2026-02-01T15:00:00Z",
    user_timezone: "America/New_York",
    started_at: "2026-02-01T14:30:00Z",
    total_changes: 5
  },
  
  // User's personal context
  user_context: {
    principles: ["Deep work is sacred - protect morning blocks"],
    constraints: ["No meetings before 9am"],
    communication_style: "concise, action-oriented",
    typical_day_structure: "..."
  },
  
  // Full data for each touched scope
  scopes: [{
    scope_id: "scp_wedding",
    scope_name: "Wedding Planning",
    sphere_id: "sph_personal",
    sphere_name: "Personal",
    
    // Scope definition (what this area of life is about)
    definition: {
      description: "Planning our August 2026 wedding",
      intentions: ["Meaningful ceremony", "Under budget"],
      constraints: ["$30k budget", "100 guests max"],
      style_guidelines: ["Elegant but not formal"],
      key_relationships: ["Fiancée", "Parents", "Wedding planner"]
    },
    
    // ALL tasks in this scope (not just changed ones)
    all_tasks: [{
      id: "task_123",
      title: "Book wedding venue",
      status: "pending",
      priority: "medium",
      due_date: "2026-02-15",
      _changed_this_session: true,       // Marker for AI
      _flagged_for_optimization: true    // Explicitly flagged by user
    }, {
      id: "task_124",
      title: "Send invitations",
      // ... full task data
      _changed_this_session: false,
      _flagged_for_optimization: false
    }],
    
    // ALL events in this scope
    all_events: [{
      id: "evt_456",
      title: "Venue walkthrough",
      start_time: "2026-02-05T10:00:00",
      _changed_this_session: false
    }],
    
    // ALL messages in this scope
    all_messages: [],
    
    // Changes made this session (for AI to understand what happened)
    session_changes: [{
      id: "change_1",
      timestamp: "2026-02-01T14:45:00Z",
      entityType: "task",
      entityId: "task_123",
      action: "update",
      before: { priority: "low" },
      after: { priority: "medium" }
    }],
    
    // Summary stats
    stats: {
      total_tasks: 15,
      completed_tasks: 3,
      pending_tasks: 12,
      changes_this_session: 1
    }
  }],
  
  // Items explicitly flagged for AI optimization
  optimization_queue: {
    task_ids: ["task_123"],
    event_ids: [],
    message_ids: [],
    // Full items for easy access
    tasks: [{ /* full task_123 data */ }],
    events: [],
    messages: []
  },
  
  // Raw change log (complete audit trail)
  change_log: [{
    id: "change_1",
    timestamp: "2026-02-01T14:45:00Z",
    entityType: "task",
    entityId: "task_123",
    action: "update",
    before: { priority: "low" },
    after: { priority: "medium" },
    scopeId: "scp_wedding"
  }]
}
```

### 2. AI Decision Output

Returned by Claude and stored in `decisions` table:

```javascript
{
  decision_id: "d_abc123",
  action: "optimize",              // optimize | create | archive
  entity_type: "task",             // task | event | message
  entity_id: "task_123",           // null for create
  scope_id: "scp_wedding",
  certainty: 0.92,                 // 0.0 - 1.0
  reasoning_summary: "Priority elevated because venue availability is time-sensitive and 3 downstream tasks depend on this being completed first.",
  
  // Full proposed entity (ready to save)
  entity: {
    id: "task_123",
    title: "Book wedding venue",
    priority: "urgent",
    scheduled_start: "2026-02-01T09:00:00",
    energy_level: "high",
    // ... all fields
  },
  
  // Explicit changes for UI diff display
  changes: [
    { field: "priority", from: "medium", to: "urgent" },
    { field: "scheduled_start", from: null, to: "2026-02-01T09:00:00" },
    { field: "energy_level", from: "medium", to: "high" }
  ]
}
```

### 3. Reasoning History Entry

Appended to `tasks.reasoning_history` when decision is applied:

```javascript
{
  timestamp: "2026-02-01T15:05:00Z",
  input_type: "argus",             // argus | manual
  change_type: "optimize",         // init | update | optimize
  
  // Links back to full context and decision
  decision_id: "d_abc123",         // → decisions table
  run_id: "r_xyz789",              // → runs table (has input_context)
  
  // AI's explanation (the "why")
  reasoning: "Priority elevated because venue availability is time-sensitive and 3 downstream tasks depend on this being completed first.",
  
  // Values AFTER this change (snapshot approach)
  priority: "urgent",
  scheduled_start: "2026-02-01T09:00:00",
  energy_level: "high",
  status: "pending",
  due_date: "2026-02-15"
}
```

---

## Traceability Chain

From any task's reasoning history entry, you can trace back to the full context:

```
reasoning_history entry
    │
    ├── decision_id ──────► decisions table
    │                           │
    │                           ├── reasoning_summary (AI explanation)
    │                           ├── proposed_entity (what AI suggested)
    │                           ├── changes (explicit diffs)
    │                           ├── certainty (confidence score)
    │                           │
    │                           └── run_id ──────► runs table
    │                                                 │
    │                                                 └── input_context (FULL CONTEXT)
    │                                                       │
    │                                                       ├── All scopes
    │                                                       ├── All tasks/events/messages
    │                                                       ├── User context
    │                                                       └── Session changes
    │
    └── run_id ────────────► (same runs table - direct link)
```

This means:
- Every AI decision can be traced to the **exact context** the AI saw
- You can replay/audit any decision with full visibility
- The `reasoning` field captures the **why** for quick reference

---

## Frontend Display

### Task Detail Modal - Reasoning History

The `TaskDetailModal.jsx` displays reasoning history with:

1. **Status Badge** - Shows current optimization status (AI Optimized, Manual, etc.)
2. **Timeline View** - Entries in reverse chronological order
3. **Diff Computation** - Frontend compares consecutive entries to show what changed
4. **Expandable Details** - Each entry expands to show:
   - Reasoning text (for AI entries)
   - Field-by-field changes with old → new values

```
┌─────────────────────────────────────────────────────┐
│ Reasoning History                                   │
├─────────────────────────────────────────────────────┤
│ [AI Icon] AI Optimized     3 changes    ▼          │
├─────────────────────────────────────────────────────┤
│ │ [Argus] Optimized by Argus  3 fields  Feb 1 3:05p│
│ │  ▼ Expanded:                                      │
│ │  ┌─────────────────────────────────────────────┐ │
│ │  │ Reasoning:                                   │ │
│ │  │ Priority elevated because venue availability│ │
│ │  │ is time-sensitive and 3 downstream tasks    │ │
│ │  │ depend on this being completed first.       │ │
│ │  ├─────────────────────────────────────────────┤ │
│ │  │ priority    medium → urgent                 │ │
│ │  │ scheduled   — → Feb 1, 9:00 AM              │ │
│ │  │ energy      medium → high                   │ │
│ │  └─────────────────────────────────────────────┘ │
│ │                                                   │
│ │ [Pencil] Updated by you   1 field    Feb 1 2:45p │
│ │                                                   │
│ │ [Plus] Created by you              Feb 1 2:30p   │
└─────────────────────────────────────────────────────┘
```

---

## Database Tables Summary

| Table | Purpose | Key Fields |
|-------|---------|------------|
| `runs` | Stores each AI optimization run | `run_id`, `input_context` (full JSON), `status`, `ai_model`, `tokens` |
| `responses` | Stores raw AI output | `response_id`, `run_id`, `raw_response`, `session_summary` |
| `decisions` | Individual AI recommendations | `decision_id`, `run_id`, `action`, `entity_type`, `reasoning_summary`, `proposed_entity`, `changes` |
| `tasks` | Task entities | `task_id`, `reasoning_history` (JSONB array), `optimization_status` |

---

## Current Limitations

### 1. Events and Messages Not Integrated

The `action_decision` endpoint only handles tasks:

```python
# In argus.py - action_decision()
if entity_type == 'task':
    if decision_action == 'create':
        await _create_task(...)     # ✅ Works
    elif decision_action == 'optimize':
        await _update_task(...)     # ✅ Works
    elif decision_action == 'archive':
        await _archive_task(...)    # ✅ Works

# ❌ No handlers for events or messages
```

**To fix**: Add `_create_event`, `_update_event`, `_classify_message` handlers.

### 2. Entity History Not Populated by AI

The `entity_history` table (used for audit trail) is NOT updated when AI decisions are applied. Only `reasoning_history` on the task is updated.

**To fix**: Also insert into `entity_history` with `change_source = 'decision'`.

### 3. Events/Messages Need reasoning_history

Events and messages don't have the `reasoning_history` pattern yet. If AI optimization is added for them, they'll need:
- `reasoning_history` JSONB column
- `optimization_status` column
- Frontend components to display the history

---

## Related Documentation

- [Argus Runs & Decisions](./modules/argus_runs.md) - API endpoints, decision structure
- [Entity History](./entity-history.md) - Audit trail system (separate from reasoning_history)
- [Backend](./backend.md) - API architecture
- [Frontend](./frontend.md) - React components
