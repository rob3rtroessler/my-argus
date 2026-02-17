# Argus AI Integration Plan

## Vision

Transform task/calendar/email management from manual data entry into a **decision review workflow**:

1. User makes quick captures and flags items for optimization
2. "GO ARGUS" bundles everything into one AI request
3. AI returns a list of **decisions** (optimizations + recommendations)
4. User reviews decisions, accepts/rejects/modifies
5. Accepted decisions are committed to the database
6. Repeat - user moves from decision session to decision session

**Goal:** Minimize time spent on task management logistics. User focuses on:
- Quick captures (rough task/note entries)
- Setting up spheres/scopes (context for AI)
- Reviewing and approving AI decisions

---

## The "GO ARGUS" Flow

```
┌─────────────────────────────────────────────────────────────────┐
│                      USER SESSION                                │
│  - Creates/edits tasks, events, notes                           │
│  - Flags items for AI optimization (🏃 running Argus icon)      │
│  - Session stored locally (React Context + localStorage)         │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼ [GO ARGUS]
┌─────────────────────────────────────────────────────────────────┐
│                 CONTEXT ASSEMBLY                                 │
│  For each touched scope:                                         │
│  - Scope definition (intentions, styles, constraints)            │
│  - All items flagged for optimization                            │
│  - Recent items (context, even if unchanged)                     │
│  - User's principles/preferences                                 │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                 AI API CALL                                      │
│  Single request to Claude/GPT-4 with structured output           │
│  Returns: List of decisions with certainty scores                │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                 DECISION REVIEW UI                               │
│  User sees all AI decisions, grouped by type                     │
│  Can: Accept ✓ | Reject ✗ | Modify ✎ | Ask for clarification ?  │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│                 COMMIT TO DATABASE                               │
│  Accepted decisions are persisted                                │
│  Reasoning history updated for each item                         │
│  optimization_status updated to 'ai_optimized'                   │
└─────────────────────────────────────────────────────────────────┘
```

---

## Key Architecture: Hybrid Response

The AI returns a **hybrid response** that includes both:

1. **Ready-to-save entities** - Full task/event/message objects that can be committed directly via existing API endpoints
2. **Change metadata** - What fields changed and why, for the diff view in the review UI

```
┌─────────────────────────────────────────────────────────────────┐
│  ArgusResult                                                     │
├─────────────────────────────────────────────────────────────────┤
│  decision_id: "dec_001"                                         │
│  action: "optimize" | "create" | "delete"                       │
│  entity_type: "task" | "event" | "message"                      │
│  certainty: 0.92                                                │
│  reasoning_summary: "Why AI made this decision..."              │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ entity (READY TO SAVE)                                   │   │
│  │ {                                                        │   │
│  │   id: 24,                                                │   │
│  │   title: "Draft stakeholder update...",                  │   │
│  │   priority: "high",                                      │   │
│  │   scheduled_start: "2026-02-02T15:00:00",               │   │
│  │   ... all fields populated                               │   │
│  │ }                                                        │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                  │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ changes (FOR DIFF VIEW)                                  │   │
│  │ [                                                        │   │
│  │   { field: "priority", from: "medium", to: "high" },    │   │
│  │   { field: "scheduled_start", from: null, to: "..." },  │   │
│  │ ]                                                        │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

**Why Hybrid?**
- `entity` → Just save it: `PUT /api/tasks/24` with the entity body
- `changes` → Show user what changed in a nice diff view
- `reasoning_summary` → Explain why AI made this decision

---

## API Request Structure

### System Prompt

```
You are Argus, a personal productivity assistant. Your role is to help the user 
manage their tasks, calendar, and communications efficiently.

You will receive:
1. User context (principles, preferences, current date/time)
2. Scope definitions (what each area of their life/work is about)
3. Items flagged for optimization (tasks, events, emails to improve)
4. Recent context items (for reference, not necessarily to change)

Your job is to:
1. OPTIMIZE flagged items (see optimization criteria below)
2. RECOMMEND new items the user might need (tasks, events, email drafts)
3. Provide CERTAINTY SCORES (0.0-1.0) for each decision
4. Explain your REASONING briefly

Output must be valid JSON matching the schema provided.
```

---

## Optimization Criteria by Entity Type

When an item is flagged for optimization, the AI should evaluate and potentially adjust ALL of the following criteria. This is the core value proposition of Argus - comprehensive optimization, not just one-off suggestions.

### Task Optimization

When a task is flagged for optimization, evaluate and adjust:

| Category | What to Optimize | Details |
|----------|-----------------|---------|
| **Scheduling** | `scheduled_start`, `scheduled_end` | Find optimal calendar slot based on energy requirements, deadlines, existing commitments, and task dependencies |
| **Priority** | `priority` | Adjust based on urgency (deadline proximity), importance (scope goals), dependencies, and impact |
| **Energy Level** | `energy_level` | Match to user's typical energy patterns (high-focus mornings, low-focus afternoons, etc.) |
| **Duration** | `estimated_minutes` | Estimate realistic time needed; flag if task should be broken into subtasks |
| **Dependencies** | `blocked_by_task_ids` | Identify tasks that must be completed first; set blocking relationships |
| **Bundling** | (suggest new tasks or grouping) | Suggest grouping similar tasks (e.g., "batch all phone calls", "do all emails at once") |
| **New Tasks** | (create recommendations) | Suggest missing preparatory or follow-up tasks that aren't explicitly listed |
| **Description** | `description` | Clarify vague descriptions, add actionable next steps, remove ambiguity |
| **Status** | `status` | Flag if task seems blocked, overdue, or should be cancelled |

**Task Optimization Prompt Extension:**
```
For each task marked for optimization:
1. SCHEDULE: Find the optimal time slot considering:
   - Task energy requirements vs user's energy patterns
   - Deadline proximity
   - Existing calendar commitments
   - Tasks that block this one (must be done first)
   
2. PRIORITIZE: Evaluate priority considering:
   - Due date urgency
   - Scope/sphere importance
   - Impact if delayed
   - Dependencies on other work
   
3. DEPENDENCIES: Identify if:
   - This task should wait for another task
   - Other tasks are waiting on this one
   - Tasks could be done in parallel
   
4. DURATION: Estimate realistic time:
   - Consider task complexity
   - Flag tasks that need to be broken down
   - Account for context-switching overhead
   
5. SUGGEST: Recommend related tasks:
   - Preparation tasks (research, gathering materials)
   - Follow-up tasks (communication, verification)
   - Blocking tasks that should exist but don't
```

### Email/Message Optimization

When an email/message is flagged for optimization:

| Category | What to Optimize | Details |
|----------|-----------------|---------|
| **Tone & Style** | Content rewriting | Match recipient expectations and scope style guidelines |
| **Timing** | `scheduled_send_time` | Suggest best send time based on recipient and content type |
| **Subject Line** | `subject` | Make it clear, actionable, and appropriate length |
| **Follow-up Tasks** | (create task recommendations) | Create tasks for commitments or action items mentioned |
| **Response Priority** | `priority` (for incoming) | Flag urgency for incoming emails that need response |
| **Draft Quality** | Content improvement | Improve clarity, brevity, professionalism; remove redundancy |
| **Recipients** | `to`, `cc` | Suggest if others should be included or removed |

### Event Optimization

When an event is flagged for optimization:

| Category | What to Optimize | Details |
|----------|-----------------|---------|
| **Scheduling** | `start_time`, `end_time` | Find time that works with energy levels and existing commitments |
| **Duration** | Length | Suggest appropriate length (not too long, not too short) |
| **Prep Tasks** | (create task recommendations) | Create preparation tasks if meeting requires prep |
| **Buffer Time** | (adjust times or create tasks) | Add travel time, transition time, or decompression time |
| **Agenda** | `description` | Suggest or improve meeting agenda |
| **Attendees** | `attendees` | Flag if key people are missing or unnecessary attendees included |
| **Conflicts** | (flag issues) | Identify scheduling conflicts or too many meetings in a row |

---

## User-Configurable Optimization Settings

Users can customize what optimization means for their workflow. These settings are stored per-tile (e.g., Tasks tile settings) and injected into the prompt.

### Task Tile Settings (accessed via gear icon)

```typescript
interface TaskTileSettings {
  // Display settings
  show_completed: boolean;
  default_sort: 'priority' | 'due_date' | 'scheduled' | 'created';
  
  // Optimization prompt customization
  optimization_prompt: string;  // User's custom additions to task optimization
  
  // Scheduling preferences
  preferred_work_hours: {
    start: string;  // "09:00"
    end: string;    // "17:00"
  };
  
  // Energy patterns
  high_energy_hours: string[];   // ["09:00-12:00"]
  low_energy_hours: string[];    // ["14:00-15:00"]
  
  // Task preferences
  max_task_duration_minutes: number;  // Break tasks longer than this
  buffer_between_tasks_minutes: number;
}
```

### Example Custom Optimization Prompt

User might add in their Task tile settings:
```
When optimizing my tasks, also consider:
- I have ADHD, so prefer shorter focused blocks (25 min max)
- Always schedule a 15-min break after high-energy tasks
- Batch similar tasks together (all calls, all emails, all writing)
- I hate context-switching, so minimize it
- If a task has been pending >7 days, suggest breaking it down or delegating
```

This gets appended to the system prompt for that user.

### Request Payload Schema

```typescript
interface ArgusRequest {
  // Session metadata
  session: {
    id: string;
    timestamp: string;
    user_timezone: string;
  };
  
  // User's overarching principles and preferences
  user_context: {
    principles: string[];           // "I value deep work in mornings"
    constraints: string[];          // "No meetings before 9am"
    communication_style: string;    // "Professional but warm"
    typical_day_structure: string;  // Description of ideal day
  };
  
  // Scopes that were touched in this session
  scopes: ScopeContext[];
  
  // Items explicitly flagged for AI optimization
  optimization_queue: {
    tasks: TaskItem[];
    events: EventItem[];
    messages: MessageItem[];
  };
}

interface ScopeContext {
  scope_id: string;
  scope_name: string;
  sphere_name: string;
  
  // Scope definition (from user setup)
  definition: {
    intentions: string[];         // What user wants to achieve
    style_guidelines: string[];   // How to communicate/act
    constraints: string[];        // Limitations, rules
    key_relationships: string[];  // Important people/stakeholders
  };
  
  // Recent items for context (last 7-14 days, or last N items)
  recent_context: {
    tasks: TaskItem[];            // Include completed for context
    events: EventItem[];
    messages: MessageItem[];
    notes: NoteItem[];
  };
  
  // Changes made this session (tracked locally, included in input_context)
  change_log: ChangeEntry[];
}

interface ChangeEntry {
  id: string;
  entityType: 'task' | 'event' | 'message';
  entityId: string | number;
  action: 'create' | 'update' | 'delete' | 'flag_optimize';
  scopeId?: number;
  before?: object;
  after?: object;
  timestamp: string;
}

interface TaskItem {
  id: number | string;            // string for temp IDs
  title: string;
  description?: string;
  status: 'pending' | 'in_progress' | 'completed' | 'blocked' | 'cancelled';
  priority: 'low' | 'medium' | 'high' | 'urgent';
  energy_level?: 'high_focus' | 'medium' | 'low_energy';
  due_date?: string;              // ISO date
  scheduled_start?: string;       // ISO datetime
  scheduled_end?: string;
  estimated_minutes?: number;
  tags?: string[];
  flagged_for_optimization: boolean;
  optimization_notes?: string;    // User's hint to AI about what to improve
}

// Similar interfaces for EventItem, MessageItem, NoteItem...
```

### Response Schema (Hybrid Approach)

The response uses a **hybrid approach** that provides:
1. **Ready-to-save entities** - Can be committed directly via existing API endpoints
2. **Change metadata** - Powers the diff view in the review UI
3. **Reasoning** - Explains why each decision was made

```typescript
interface ArgusResponse {
  run_id: string;
  processed_at: string;
  
  // All results (optimizations + recommendations)
  results: ArgusResult[];
  
  // Summary for user
  summary: {
    total_results: number;
    by_action: {
      optimizations: number;        // Changes to existing items
      creates: number;              // New recommended items
      deletes: number;              // Items suggested for removal
    };
    by_entity: {
      tasks: number;
      events: number;
      messages: number;
    };
    high_confidence_count: number;  // certainty >= 0.8
    needs_review_count: number;     // certainty < 0.6
  };
  
  // Estimated cost of this request
  usage: {
    input_tokens: number;
    output_tokens: number;
    estimated_cost_usd: number;
  };
}

interface ArgusResult {
  // === METADATA (for review UI) ===
  decision_id: string;              // UUID for this decision
  action: 'optimize' | 'create' | 'delete';
  entity_type: 'task' | 'event' | 'message' | 'note';
  original_id: number | string | null;  // null for creates
  scope_id: string;
  
  certainty: number;                // 0.0 - 1.0
  reasoning_summary: string;        // Brief explanation (1-2 sentences)
  
  // === THE ENTITY (ready to save) ===
  // This is the full entity with all fields populated
  // For optimizations: the updated version
  // For creates: the new item (id will be null, assigned on save)
  entity: TaskEntity | EventEntity | MessageEntity | NoteEntity;
  
  // === CHANGES (for diff view) ===
  // null for creates (no "before" to compare)
  // For optimizations: list of what changed
  changes: FieldChange[] | null;
  
  // === RELATIONSHIPS ===
  // Other decisions this one relates to
  related_decision_ids?: string[];
}

interface FieldChange {
  field: string;                    // e.g., "priority", "scheduled_start"
  from: any;                        // Original value (null if was empty)
  to: any;                          // New value
  reasoning?: string;               // Why this specific field changed
}

// Entity interfaces match your existing API models
interface TaskEntity {
  id: number | null;                // null for new tasks
  title: string;
  description: string | null;
  status: 'pending' | 'in_progress' | 'completed' | 'blocked' | 'cancelled';
  priority: 'low' | 'medium' | 'high' | 'urgent';
  energy_level: 'high_focus' | 'medium' | 'low_energy' | null;
  sphere_id: string | null;
  scope_id: string | null;
  due_date: string | null;          // ISO date
  scheduled_start: string | null;   // ISO datetime
  scheduled_end: string | null;
  estimated_minutes: number | null;
  tags: string[] | null;
  // Note: optimization_status will be set to 'ai_optimized' on commit
}

interface EventEntity {
  id: string | null;
  title: string;
  description: string | null;
  start_time: string;               // ISO datetime
  end_time: string;
  location: string | null;
  scope_id: string | null;
  attendees: string[] | null;
}

interface MessageEntity {
  id: string | null;
  type: 'email_draft' | 'slack_draft';
  to: string[];
  cc: string[] | null;
  subject: string;
  body: string;
  scope_id: string | null;
  tone_notes: string | null;        // AI's notes on tone used
}
```

### Why Hybrid?

| Approach | Pros | Cons |
|----------|------|------|
| **Decision-only** | Clear audit trail | Must reconstruct entity to save |
| **Entity-only** | Ready to save | Hard to show what changed |
| **Hybrid (ours)** | Both benefits | Slightly larger response |

The hybrid approach means:
- **Review UI**: Show `changes` array as diff, `reasoning_summary` explains why
- **User edits**: Modify `entity` directly in the review modal
- **Commit**: Save `entity` via existing `PUT /api/tasks/:id` or `POST /api/tasks`

---

## OpenAI Structured Outputs (Schema Enforcement)

We use OpenAI's **Structured Outputs** feature to guarantee the response matches our schema exactly. This is done by providing a JSON Schema in the `response_format` parameter.

### Python API Call Structure

```python
import openai
from datetime import datetime

def call_argus_api(session_context: dict) -> dict:
    """
    Call OpenAI with structured outputs to get Argus decisions.
    """
    
    response = openai.chat.completions.create(
        model="gpt-4o",
        
        # THIS IS THE KEY: Structured outputs with strict schema
        response_format={
            "type": "json_schema",
            "json_schema": {
                "name": "argus_response",
                "strict": True,
                "schema": ARGUS_RESPONSE_SCHEMA  # Defined below
            }
        },
        
        messages=[
            {
                "role": "system",
                "content": ARGUS_SYSTEM_PROMPT  # Defined below
            },
            {
                "role": "user", 
                "content": json.dumps(session_context)
            }
        ],
        
        temperature=0.7,  # Some creativity for recommendations
        max_tokens=4096,  # Enough for ~10-15 results
    )
    
    # Response is guaranteed to match our schema
    return json.loads(response.choices[0].message.content)
```

### JSON Schema for Structured Outputs

```python
ARGUS_RESPONSE_SCHEMA = {
    "type": "object",
    "properties": {
        "run_id": {
            "type": "string",
            "description": "Echo back the run ID from the request"
        },
        "processed_at": {
            "type": "string",
            "description": "ISO timestamp of when processing completed"
        },
        "results": {
            "type": "array",
            "description": "All optimization results and recommendations",
            "items": {
                "$ref": "#/$defs/ArgusResult"
            }
        },
        "summary": {
            "$ref": "#/$defs/Summary"
        }
    },
    "required": ["run_id", "processed_at", "results", "summary"],
    "additionalProperties": False,
    
    "$defs": {
        "ArgusResult": {
            "type": "object",
            "properties": {
                "decision_id": {
                    "type": "string",
                    "description": "Unique ID for this decision (generate UUID)"
                },
                "action": {
                    "type": "string",
                    "enum": ["optimize", "create", "delete"],
                    "description": "What action this result represents"
                },
                "entity_type": {
                    "type": "string",
                    "enum": ["task", "event", "message"],
                    "description": "Type of entity affected"
                },
                "original_id": {
                    "type": ["string", "integer", "null"],
                    "description": "ID of existing entity (null for creates)"
                },
                "scope_id": {
                    "type": "string",
                    "description": "Scope this result belongs to"
                },
                "certainty": {
                    "type": "number",
                    "minimum": 0,
                    "maximum": 1,
                    "description": "Confidence score 0.0-1.0"
                },
                "reasoning_summary": {
                    "type": "string",
                    "description": "Brief explanation of why this decision was made (1-2 sentences)"
                },
                "entity": {
                    "oneOf": [
                        {"$ref": "#/$defs/TaskEntity"},
                        {"$ref": "#/$defs/EventEntity"},
                        {"$ref": "#/$defs/MessageEntity"}
                    ],
                    "description": "The full entity, ready to save"
                },
                "changes": {
                    "type": ["array", "null"],
                    "items": {"$ref": "#/$defs/FieldChange"},
                    "description": "What changed (null for creates)"
                },
                "related_decision_ids": {
                    "type": ["array", "null"],
                    "items": {"type": "string"},
                    "description": "IDs of related decisions"
                }
            },
            "required": ["decision_id", "action", "entity_type", "scope_id", 
                        "certainty", "reasoning_summary", "entity", "changes"],
            "additionalProperties": False
        },
        
        "TaskEntity": {
            "type": "object",
            "properties": {
                "id": {"type": ["integer", "string", "null"]},
                "title": {"type": "string"},
                "description": {"type": ["string", "null"]},
                "status": {
                    "type": "string",
                    "enum": ["pending", "in_progress", "completed", "blocked", "cancelled"]
                },
                "priority": {
                    "type": "string",
                    "enum": ["low", "medium", "high", "urgent"]
                },
                "energy_level": {
                    "type": ["string", "null"],
                    "enum": ["high_focus", "medium", "low_energy", null]
                },
                "sphere_id": {"type": ["string", "null"]},
                "scope_id": {"type": ["string", "null"]},
                "due_date": {"type": ["string", "null"], "description": "ISO date"},
                "scheduled_start": {"type": ["string", "null"], "description": "ISO datetime"},
                "scheduled_end": {"type": ["string", "null"], "description": "ISO datetime"},
                "estimated_minutes": {"type": ["integer", "null"]},
                "tags": {
                    "type": ["array", "null"],
                    "items": {"type": "string"}
                }
            },
            "required": ["title", "status", "priority"],
            "additionalProperties": False
        },
        
        "EventEntity": {
            "type": "object",
            "properties": {
                "id": {"type": ["string", "null"]},
                "title": {"type": "string"},
                "description": {"type": ["string", "null"]},
                "start_time": {"type": "string", "description": "ISO datetime"},
                "end_time": {"type": "string", "description": "ISO datetime"},
                "location": {"type": ["string", "null"]},
                "scope_id": {"type": ["string", "null"]},
                "attendees": {
                    "type": ["array", "null"],
                    "items": {"type": "string"}
                }
            },
            "required": ["title", "start_time", "end_time"],
            "additionalProperties": False
        },
        
        "MessageEntity": {
            "type": "object",
            "properties": {
                "id": {"type": ["string", "null"]},
                "type": {
                    "type": "string",
                    "enum": ["email_draft", "slack_draft"]
                },
                "to": {
                    "type": "array",
                    "items": {"type": "string"}
                },
                "cc": {
                    "type": ["array", "null"],
                    "items": {"type": "string"}
                },
                "subject": {"type": "string"},
                "body": {"type": "string"},
                "scope_id": {"type": ["string", "null"]},
                "tone_notes": {"type": ["string", "null"]}
            },
            "required": ["type", "to", "subject", "body"],
            "additionalProperties": False
        },
        
        "FieldChange": {
            "type": "object",
            "properties": {
                "field": {"type": "string", "description": "Name of the field that changed"},
                "from": {"description": "Original value (any type, or null)"},
                "to": {"description": "New value (any type)"},
                "reasoning": {"type": ["string", "null"], "description": "Why this field changed"}
            },
            "required": ["field", "from", "to"],
            "additionalProperties": False
        },
        
        "Summary": {
            "type": "object",
            "properties": {
                "total_results": {"type": "integer"},
                "by_action": {
                    "type": "object",
                    "properties": {
                        "optimizations": {"type": "integer"},
                        "creates": {"type": "integer"},
                        "deletes": {"type": "integer"}
                    },
                    "required": ["optimizations", "creates", "deletes"]
                },
                "by_entity": {
                    "type": "object",
                    "properties": {
                        "tasks": {"type": "integer"},
                        "events": {"type": "integer"},
                        "messages": {"type": "integer"}
                    },
                    "required": ["tasks", "events", "messages"]
                },
                "high_confidence_count": {
                    "type": "integer",
                    "description": "Results with certainty >= 0.8"
                },
                "needs_review_count": {
                    "type": "integer", 
                    "description": "Results with certainty < 0.6"
                }
            },
            "required": ["total_results", "by_action", "by_entity", 
                        "high_confidence_count", "needs_review_count"],
            "additionalProperties": False
        }
    }
}
```

### System Prompt

```python
ARGUS_SYSTEM_PROMPT = """You are Argus, a personal productivity assistant. Your role is to help 
the user manage their tasks, calendar, and communications efficiently.

You will receive a JSON object containing:
1. `session` - Session metadata (id, timestamp, timezone)
2. `user_context` - User's principles, constraints, and preferences
3. `scopes` - Context for each scope (definition + recent items + session changes)
4. `optimization_queue` - Items explicitly flagged for optimization

Your job is to:

1. **OPTIMIZE** items in the optimization queue:
   - Improve scheduling based on user's typical day structure
   - Adjust priorities based on context and deadlines
   - Enhance titles/descriptions to be clearer and more actionable
   - Assign energy levels if missing
   - Estimate durations if missing

2. **RECOMMEND** new items the user might need:
   - Follow-up tasks that are commonly needed
   - Events that should be scheduled
   - Email drafts related to tasks being worked on

3. For each result, provide:
   - `certainty` score (0.0-1.0) - how confident you are
   - `reasoning_summary` - brief explanation (1-2 sentences)
   - `entity` - the full item ready to save
   - `changes` - what you modified (for optimizations)

Guidelines:
- Respect user's constraints (e.g., "no meetings before 9am")
- Match user's communication style for message drafts
- High certainty (0.8+) for obvious improvements
- Lower certainty (0.5-0.7) for suggestions the user should review
- Generate UUIDs for decision_id fields (format: dec_xxx)

Return your response as JSON matching the provided schema exactly."""
```

### Why Structured Outputs?

| Approach | Reliability | Complexity |
|----------|-------------|------------|
| "Return JSON" in prompt | ~80% valid | Low |
| `response_format: json_object` | ~95% valid | Low |
| **Structured Outputs (ours)** | **100% valid** | Medium |

With structured outputs, OpenAI **guarantees** the response matches our schema. No parsing errors, no missing fields, no invalid enum values. This is critical for a production system.

---

## Example API Call

### Request

```json
{
  "session": {
    "id": "sess_abc123",
    "timestamp": "2026-02-01T14:30:00Z",
    "user_timezone": "America/New_York"
  },
  "user_context": {
    "principles": [
      "Deep work is sacred - protect morning blocks",
      "Family time after 6pm is non-negotiable",
      "Respond to direct reports within 4 hours"
    ],
    "constraints": [
      "No meetings before 9:30am",
      "Wednesdays are meeting-free"
    ],
    "communication_style": "Professional, concise, warm but direct",
    "typical_day_structure": "Deep work 6-9am, meetings 10am-3pm, admin 3-5pm"
  },
  "scopes": [
    {
      "scope_id": "scope_work_project_alpha",
      "scope_name": "Project Alpha",
      "sphere_name": "Work",
      "definition": {
        "intentions": [
          "Ship MVP by end of Q1",
          "Keep stakeholders informed weekly"
        ],
        "style_guidelines": [
          "Technical updates should be jargon-free for exec audience"
        ],
        "constraints": [
          "Budget freeze - no new tools",
          "Team is at capacity"
        ],
        "key_relationships": ["Sarah (PM)", "Dev Team", "VP Engineering"]
      },
      "recent_context": {
        "tasks": [
          {
            "id": 1,
            "title": "Review API design doc",
            "status": "completed",
            "priority": "high",
            "flagged_for_optimization": false
          },
          {
            "id": 2,
            "title": "Sprint planning prep",
            "status": "pending",
            "priority": "medium",
            "due_date": "2026-02-03",
            "flagged_for_optimization": false
          }
        ],
        "events": [
          {
            "id": "evt_1",
            "title": "Weekly Standup",
            "start": "2026-02-03T10:00:00",
            "end": "2026-02-03T10:30:00",
            "recurring": true
          }
        ],
        "messages": [],
        "notes": []
      },
      "change_log": [
        {
          "id": "chg_1",
          "entityType": "task",
          "entityId": "temp_1",
          "action": "create",
          "scopeId": 1,
          "before": null,
          "after": {
            "id": "temp_1",
            "title": "update stakeholders on delay",
            "status": "pending",
            "priority": "medium"
          },
          "timestamp": "2026-02-01T14:25:00Z"
        }
      ]
    }
  ],
  "optimization_queue": {
    "tasks": [
      {
        "id": "temp_1",
        "title": "update stakeholders on delay",
        "description": "",
        "status": "pending",
        "priority": "medium",
        "flagged_for_optimization": true,
        "optimization_notes": "Need to figure out timing and write email"
      }
    ],
    "events": [],
    "messages": []
  }
}
```

### Response (Hybrid Format)

```json
{
  "run_id": "run_abc123",
  "processed_at": "2026-02-01T14:30:05Z",
  
  "results": [
    {
      "decision_id": "dec_001",
      "action": "optimize",
      "entity_type": "task",
      "original_id": "temp_1",
      "scope_id": "scope_work_project_alpha",
      "certainty": 0.92,
      "reasoning_summary": "Made the task specific and actionable. Elevated priority since stakeholder communication about delays should be high priority to maintain trust. Scheduled in your admin block tomorrow.",
      
      "entity": {
        "id": "temp_1",
        "title": "Draft stakeholder update: Q1 timeline adjustment",
        "description": "Communicate the 2-week timeline shift for MVP launch. Include: reason (API integration complexity), mitigation steps, revised milestones. Keep it concise for exec audience.",
        "status": "pending",
        "priority": "high",
        "energy_level": "medium",
        "sphere_id": "sphere_work",
        "scope_id": "scope_work_project_alpha",
        "due_date": "2026-02-02",
        "scheduled_start": "2026-02-02T15:00:00",
        "scheduled_end": "2026-02-02T15:30:00",
        "estimated_minutes": 30,
        "tags": ["stakeholder", "communication"]
      },
      
      "changes": [
        { "field": "title", "from": "update stakeholders on delay", "to": "Draft stakeholder update: Q1 timeline adjustment" },
        { "field": "description", "from": "", "to": "Communicate the 2-week timeline shift..." },
        { "field": "priority", "from": "medium", "to": "high" },
        { "field": "energy_level", "from": null, "to": "medium" },
        { "field": "estimated_minutes", "from": null, "to": 30 },
        { "field": "scheduled_start", "from": null, "to": "2026-02-02T15:00:00" }
      ],
      
      "related_decision_ids": ["dec_002"]
    },
    
    {
      "decision_id": "dec_002",
      "action": "create",
      "entity_type": "message",
      "original_id": null,
      "scope_id": "scope_work_project_alpha",
      "certainty": 0.78,
      "reasoning_summary": "You mentioned needing to write an email. Here's a draft based on your communication style (professional, concise, warm) and the scope context.",
      
      "entity": {
        "id": null,
        "type": "email_draft",
        "to": ["VP Engineering", "Sarah (PM)"],
        "cc": null,
        "subject": "Project Alpha: Revised Q1 Timeline",
        "body": "Hi team,\n\nQuick update on Project Alpha's timeline.\n\n**What's changed:** We're adjusting our MVP target by 2 weeks (new date: March 15).\n\n**Why:** The payment API integration proved more complex than estimated. The team identified this during implementation and we chose to do it right rather than accumulate tech debt.\n\n**What we're doing:**\n- Daily syncs on the integration work\n- Parallel testing to recover time\n- I'll provide weekly updates until we're back on track\n\n**Impact:** Customer pilot timing remains unchanged. We have buffer built in.\n\nHappy to discuss in more detail. Let me know if you have questions.\n\nBest,\n[Your name]",
        "scope_id": "scope_work_project_alpha",
        "tone_notes": "Professional, transparent, solution-oriented"
      },
      
      "changes": null,
      
      "related_decision_ids": ["dec_001"]
    },
    
    {
      "decision_id": "dec_003",
      "action": "create",
      "entity_type": "task",
      "original_id": null,
      "scope_id": "scope_work_project_alpha",
      "certainty": 0.65,
      "reasoning_summary": "Given the delay communication, you may want to proactively update the project tracker/roadmap. This is a common follow-up action.",
      
      "entity": {
        "id": null,
        "title": "Update Project Alpha roadmap with revised dates",
        "description": "Adjust milestones in project tracker to reflect 2-week shift. Update any dependent workstreams.",
        "status": "pending",
        "priority": "medium",
        "energy_level": "low_energy",
        "sphere_id": "sphere_work",
        "scope_id": "scope_work_project_alpha",
        "due_date": "2026-02-03",
        "scheduled_start": null,
        "scheduled_end": null,
        "estimated_minutes": 15,
        "tags": ["roadmap", "planning"]
      },
      
      "changes": null
    }
  ],
  
  "summary": {
    "total_results": 3,
    "by_action": {
      "optimizations": 1,
      "creates": 2,
      "deletes": 0
    },
    "by_entity": {
      "tasks": 2,
      "events": 0,
      "messages": 1
    },
    "high_confidence_count": 1,
    "needs_review_count": 1
  },
  
  "usage": {
    "input_tokens": 4850,
    "output_tokens": 1200,
    "estimated_cost_usd": 0.06
  }
}
```

### How to Use the Response

```
┌─────────────────────────────────────────────────────────────────┐
│                    COMMIT FLOW                                   │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  1. DISPLAY RESULTS IN REVIEW UI                                │
│     - Show each result as a card                                │
│     - For optimizations: show diff using `changes` array        │
│     - For creates: show full `entity` preview                   │
│     - Show `certainty` as confidence badge                      │
│     - Show `reasoning_summary` as explanation                   │
│                                                                  │
│  2. USER REVIEWS & EDITS                                        │
│     - User can Accept ✓, Reject ✗, or Modify ✎ each result     │
│     - Modifications edit the `entity` directly                  │
│     - Rejected results are discarded                            │
│                                                                  │
│  3. COMMIT ACCEPTED RESULTS                                     │
│     For each accepted result:                                   │
│                                                                  │
│     if (action === 'optimize') {                                │
│       // Update existing entity                                 │
│       PUT /api/{entity_type}s/{original_id}                     │
│       body: result.entity                                       │
│       + set optimization_status = 'ai_optimized'                │
│       + append to reasoning_history                             │
│     }                                                           │
│                                                                  │
│     if (action === 'create') {                                  │
│       // Create new entity                                      │
│       POST /api/{entity_type}s                                  │
│       body: result.entity                                       │
│       + set optimization_status = 'ai_optimized'                │
│       + set ai_generated = true                                 │
│     }                                                           │
│                                                                  │
│     if (action === 'delete') {                                  │
│       // Mark as deleted (or soft delete)                       │
│       DELETE /api/{entity_type}s/{original_id}                  │
│     }                                                           │
│                                                                  │
│  4. CLEAR SESSION                                               │
│     - Clear local session state                                 │
│     - Clear optimization queue                                  │
│     - Refresh data from server                                  │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## Token Management Strategy

### Problem
A rich session context could easily exceed token limits (Claude: 200K, GPT-4: 128K).

### Solutions

1. **Sliding Window Context**
   - Only include items from last 7-14 days
   - Prioritize: flagged items > recent changes > completed items
   - Summarize old items instead of full details

2. **Scope Prioritization**
   - Only send scopes that were actually touched
   - For context-only scopes, send summaries not full items

3. **Progressive Detail**
   - First pass: titles and metadata only
   - If AI needs more detail on specific items, make follow-up call

4. **Chunked Processing**
   - If too many scopes touched, process in batches
   - Maintain decision coherence across batches

### Estimated Token Usage

| Component | Est. Tokens |
|-----------|-------------|
| System prompt | ~500 |
| User context | ~300 |
| Per scope (definition) | ~200 |
| Per task (full) | ~100 |
| Per task (summary) | ~30 |
| Per event | ~80 |
| Per message | ~200 |
| Response overhead | ~1000 |

**Example:** 3 scopes × (200 + 10 tasks × 50) = 2,100 tokens context

---

## Database Schema for Run Persistence

While active sessions are tracked in localStorage for performance, completed runs (when user clicks "GO ARGUS") and their decisions are persisted to the database for audit trails and analytics.

**Schema:** `dev.decisions`

**Notebooks:**
- `notebooks/core/init.py` → Creates `bronze_run` (input) + `bronze_response` (output)
- `notebooks/decisions/init.py` → Creates `bronze_decision` (parsed)

### Data Flow

```
bronze_run (input context)        ← core/init.py
      │
      ▼ [AI Call]
bronze_response (raw AI output)   ← core/init.py
      │
      ▼ [Parse]
bronze_decision (for review)      ← decisions/init.py
```

### Tables

```sql
-- ============================================
-- BRONZE_RUNS (in notebooks/core/init.py)
-- Tracks each "GO ARGUS" invocation - INPUT side
-- ============================================
CREATE TABLE IF NOT EXISTS dev.decisions.bronze_run (
    -- Identity
    run_id              STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Status (active, processing, completed, failed)
    status              STRING,
    
    -- Timing
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    
    -- Context (full JSON sent to AI - the source of truth for INPUT)
    -- Includes: session, user_context, scopes, optimization_queue, change_log
    input_context       STRING,
    
    -- Counts (for quick analytics without parsing JSON)
    task_count          INT,
    event_count         INT,
    message_count       INT,
    optimization_count  INT,
    
    -- AI call metadata
    ai_model            STRING,
    prompt_tokens       INT,
    completion_tokens   INT,
    total_tokens        INT,
    estimated_cost_usd  DECIMAL(10, 6),
    ai_response_time_ms INT,
    
    -- Error handling
    error_message       STRING,           -- If status = 'failed'
    
    -- Audit
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    
    CONSTRAINT pk_runs PRIMARY KEY (run_id)
);

-- ============================================
-- BRONZE_RESPONSES (in notebooks/decisions/init.py)
-- Raw AI response - OUTPUT side
-- ============================================
CREATE TABLE IF NOT EXISTS dev.decisions.bronze_response (
    -- Identity
    response_id         STRING NOT NULL,
    run_id              STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Raw response (the source of truth for OUTPUT)
    raw_response        STRING,           -- Full JSON from OpenAI
    
    -- Extracted summary (for quick access)
    session_summary     STRING,
    warnings            ARRAY<STRING>,
    decision_count      INT,
    
    -- Timing
    received_at         TIMESTAMP,
    parsed_at           TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP,
    
    CONSTRAINT pk_responses PRIMARY KEY (response_id)
);

-- ============================================
-- BRONZE_DECISIONS (in notebooks/decisions/init.py)
-- Parsed decisions for user review
-- ============================================
CREATE TABLE IF NOT EXISTS dev.decisions.bronze_decision (
    -- Identity
    decision_id         STRING NOT NULL,
    run_id              STRING NOT NULL,
    response_id         STRING NOT NULL,
    user_id             INT NOT NULL,
    
    -- Decision details
    action              STRING NOT NULL,          -- optimize, create, archive
    entity_type         STRING NOT NULL,          -- task, event, message
    entity_id           STRING,                   -- null for create actions
    scope_id            STRING,                   -- which scope this relates to
    
    -- AI reasoning
    certainty           DECIMAL(3, 2),            -- 0.00 to 1.00
    reasoning_summary   STRING,
    
    -- Proposed entity (full JSON, ready to save)
    proposed_entity     STRING,
    
    -- Changes (JSON array of field/from/to)
    changes             STRING,
    
    -- User response (pending, accepted, rejected, modified)
    user_action         STRING,
    user_modified_entity STRING,                  -- If user modified the proposal
    user_feedback       STRING,                   -- Optional feedback
    actioned_at         TIMESTAMP,
    
    -- Applied tracking
    applied             BOOLEAN,                  -- Was this decision applied to the entity?
    applied_at          TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP,
    
    CONSTRAINT pk_decisions PRIMARY KEY (decision_id)
);
```

**Notes:**
- No separate changes table - `change_log` is stored in `bronze_run.input_context`
- Full audit trail: `input_context` (what we sent) + `raw_response` (what AI returned)
- Decisions are derived from responses for easier querying and individual tracking

### Data Flow

```
┌─────────────────────────────────────────────────────────────────┐
│  LOCAL SESSION (localStorage + React Context)                    │
│                                                                  │
│  User editing → changes tracked locally                          │
│  - Fast, no network latency                                      │
│  - Survives page refresh                                         │
│  - Cleared after 24 hours of inactivity                         │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼ [GO ARGUS clicked]
┌─────────────────────────────────────────────────────────────────┐
│  PERSIST TO DATABASE (bronze_run)                               │
│                                                                  │
│  1. Create bronze_run row (status='processing')                 │
│     - input_context contains EVERYTHING sent to AI               │
│  2. Call OpenAI API                                              │
│  3. Update bronze_run with AI metadata and summary              │
│  4. Create bronze_decision rows (user_action='pending')         │
│  5. Update run status='completed'                                │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│  USER REVIEWS DECISIONS                                          │
│                                                                  │
│  Each accept/reject/modify updates argus_decisions:              │
│  - user_action = 'accepted' | 'rejected' | 'modified'            │
│  - user_modified_entity = edited JSON (if modified)              │
│  - reviewed_at = timestamp                                       │
│                                                                  │
│  On commit:                                                      │
│  - committed_entity_id = ID of created/updated entity            │
│  - committed_at = timestamp                                      │
└─────────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│  SESSION COMPLETE                                                │
│                                                                  │
│  Update argus_sessions:                                          │
│  - status = 'committed'                                          │
│  - completed_at = timestamp                                      │
│  - accepted_count, rejected_count, modified_count                │
│                                                                  │
│  Clear localStorage session                                      │
└─────────────────────────────────────────────────────────────────┘
```

### Analytics Queries

```sql
-- User's acceptance rate over time
SELECT 
    DATE_TRUNC('week', r.completed_at) as week,
    COUNT(DISTINCT r.run_id) as runs,
    SUM(d.accepted_count) as accepted,
    SUM(d.rejected_count) as rejected,
    ROUND(SUM(d.accepted_count) * 100.0 / NULLIF(r.decision_count, 0), 1) as accept_rate
FROM dev.decisions.bronze_run r
LEFT JOIN dev.decisions.v_runs_summary d ON r.run_id = d.run_id
WHERE r.user_id = :user_id AND r.status = 'completed'
GROUP BY 1
ORDER BY 1 DESC;

-- Most common rejection reasons
SELECT 
    d.user_feedback,
    COUNT(*) as count
FROM dev.decisions.bronze_decision d
WHERE d.user_action = 'rejected' AND d.user_feedback IS NOT NULL
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;

-- AI cost tracking
SELECT 
    DATE_TRUNC('day', submitted_at) as day,
    COUNT(*) as sessions,
    SUM(estimated_cost_usd) as total_cost,
    AVG(ai_response_time_ms) as avg_latency_ms
FROM dev.decisions.bronze_run
WHERE status = 'completed'
GROUP BY 1
ORDER BY 1 DESC;
```
Plus system + response = ~4,000 tokens total (well within limits)

---

## Decision Review UI Concept

```
┌─────────────────────────────────────────────────────────────────┐
│  ARGUS DECISIONS                                    Session #42 │
│  3 decisions ready for review                                   │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ 🎯 HIGH CONFIDENCE (92%)                    [✓] [✗] [✎] │   │
│  │ Task Optimization: "update stakeholders..."              │   │
│  │ ───────────────────────────────────────────────────────  │   │
│  │ title: "update stakeholders" → "Draft stakeholder..."    │   │
│  │ priority: medium → high                                  │   │
│  │ scheduled: (none) → Tomorrow 3:00 PM                     │   │
│  │ + 3 more changes                                         │   │
│  │                                                          │   │
│  │ 💭 "Stakeholder comms about delays should be high        │   │
│  │     priority to maintain trust..."                       │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ 📧 GOOD CONFIDENCE (78%)                    [✓] [✗] [✎] │   │
│  │ New Email Draft: "Project Alpha: Revised Q1 Timeline"    │   │
│  │ ───────────────────────────────────────────────────────  │   │
│  │ To: VP Engineering, Sarah (PM)                           │   │
│  │ Preview: "Hi team, Quick update on Project Alpha's..."   │   │
│  │ [View Full Draft]                                        │   │
│  │                                                          │   │
│  │ 💭 "Based on your communication style (professional,     │   │
│  │     concise, warm)..."                                   │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ 💡 SUGGESTION (65%)                         [✓] [✗] [✎] │   │
│  │ Recommended Task: "Update Project Alpha roadmap..."      │   │
│  │ ───────────────────────────────────────────────────────  │   │
│  │ This is a common follow-up action after delay comms.     │   │
│  │ Due: Feb 3 | Est: 15 min | Energy: Low                   │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                 │
├─────────────────────────────────────────────────────────────────┤
│  [Accept All High Confidence]  [Review Later]  [Commit Selected]│
└─────────────────────────────────────────────────────────────────┘
```

---

## Implementation Phases

### Phase 1: Session Infrastructure ← CURRENT
- [ ] Create `SessionContext` for tracking local changes
  - Track creates, updates, deletes for tasks/events/messages
  - Store before/after snapshots for each change
  - Maintain optimization queue (flagged items)
- [ ] Implement localStorage persistence (survive refresh)
- [ ] Add "pending changes" indicator to UI header
- [ ] "GO ARGUS" button triggers context assembly

### Phase 2: Context Assembly
- [ ] Build `assembleArgusContext()` function
  - Gather touched scopes (from session changes)
  - Include scope definitions (intentions, constraints, styles)
  - Include recent items for context (last 7-14 days)
  - Include optimization queue items
  - Add user context (principles, preferences)
- [ ] Token estimation before sending
- [ ] Cost preview in UI

### Phase 3: OpenAI Integration
- [ ] Create backend endpoint: `POST /api/argus/optimize`
- [ ] OpenAI API call with structured outputs (JSON mode)
- [ ] System prompt with Argus personality
- [ ] Parse hybrid response (entities + changes)
- [ ] Handle errors, rate limits, timeouts

### Phase 4: Decision Review UI
- [ ] Create `DecisionsPage` or modal component
- [ ] Result cards showing:
  - Confidence badge (High/Good/Suggestion)
  - Entity preview (task, event, message)
  - Diff view for optimizations (before → after)
  - Full preview for creates
  - Reasoning summary
- [ ] Actions: Accept ✓ | Reject ✗ | Modify ✎
- [ ] Batch accept high-confidence items
- [ ] Edit mode for modifying entities before accept

### Phase 5: Commit & History
- [ ] Commit accepted results via existing API endpoints
  - `PUT /api/tasks/:id` for optimizations
  - `POST /api/tasks` for creates
- [ ] Update `optimization_status` to 'ai_optimized'
- [ ] Append to `reasoning_history` with AI decision details
- [ ] Clear session after successful commit
- [ ] Refresh data from server

### Phase 6: Polish & Learning
- [ ] Track accept/reject patterns (for future improvements)
- [ ] Optional "Why rejected?" feedback
- [ ] Session history (view past Argus sessions)
- [ ] Undo last commit (within time window)

---

## Technical Decisions

| Decision | Choice | Rationale |
|----------|--------|-----------|
| **AI Provider** | OpenAI (GPT-4o) | User has API key, good cost/performance |
| **Session Storage** | React Context + localStorage | Fast UI + survives refresh |
| **Response Format** | Hybrid (entity + changes) | Ready-to-save + easy diff view |
| **Commit Strategy** | Individual API calls | Use existing endpoints, easier rollback |

---

## Open Questions

1. **Offline Handling:** What if API is unavailable?
   - Queue session for later processing
   - Allow manual commit without AI

2. **Cost Controls:**
   - Show estimated cost before sending
   - Warn if session is unusually large (>$0.25)
   - Consider caching scope definitions

3. **Privacy:**
   - All data goes to OpenAI
   - Consider scope-level "private" flag (skip AI)
   - Clear what data is sent in UI

4. **Multi-Device:**
   - Session started on laptop, continue on phone?
   - Would require session sync infrastructure (future)

5. **Conflict Resolution:**
   - What if server data changed during session?
   - Optimistic merge vs show conflicts?

---

## Next Steps

1. ~~**Validate this plan**~~ ✓ (Hybrid approach confirmed)
2. **Implement SessionContext** - Local change tracking with localStorage
3. **Build context assembly** - Gather all data for API call
4. **Create OpenAI endpoint** - Backend route with structured outputs
5. **Build Decision Review UI** - Cards with accept/reject/modify
