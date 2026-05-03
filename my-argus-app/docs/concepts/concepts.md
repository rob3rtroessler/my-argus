# Argus Core Concepts

> Key terminology and mental models for understanding the Argus system.

---

## Spheres & Scopes

The organizational hierarchy for all entities in Argus:

| Level | Description | Examples |
|-------|-------------|----------|
| **Sphere** | Top-level life area | "Work", "Personal", "Health", "Leverett House" |
| **Scope** | Project/focus within a sphere | "Project Alpha", "Wedding Planning", "Tutor Hiring" |

Every task, event, message, and note belongs to a scope, which belongs to a sphere.

---

## Entities

The core data types managed by Argus:

| Entity | Description | Key Fields |
|--------|-------------|------------|
| **Task** | Action items with due dates | `title`, `status`, `priority`, `due_date`, `scheduled_start` |
| **Event** | Calendar events (local or Google-synced) | `title`, `start_time`, `end_time`, `google_event_id` |
| **Message** | Emails synced from Gmail | `subject`, `from_email`, `thread_id`, `gmail_is_sent` |
| **Note** | Freeform notes and linked documents | `title`, `content`, `document_type` |

---

## Entity History

All changes to entities are tracked in the `entity_history` table:

| Field | Purpose |
|-------|---------|
| `entity_type` | Which entity (task, event, message, note) |
| `entity_id` | The specific record |
| `field_name` | What field changed |
| `old_value` / `new_value` | Before/after values |
| `change_source` | Who made the change: `user`, `ai`, `rule`, `sync` |
| `created_at` | When the change occurred |

See [entity-history.md](../features/entity-history.md) for full implementation details.

---

## Argus AI

The AI optimization engine powered by Claude that can:

- **Prioritize** - Rank tasks by importance and urgency
- **Schedule** - Find optimal times for tasks on your calendar
- **Draft** - Compose email responses based on context
- **Create** - Suggest new tasks or events based on messages
- **Link** - Connect related entities across spheres/scopes

### AI Flow

```
Session Context → Argus Run → Decisions → User Action → Entity Updates
```

| Component | Description |
|-----------|-------------|
| **Session** | Snapshot of user context (tasks, events, messages, calendar window) |
| **Run** | Single AI optimization execution |
| **Decision** | Proposed action (schedule task, draft email, create event) |
| **Action** | User accepts/rejects/modifies decision |

See [argus-runs.md](../modules/argus-runs.md) for the complete flow.

---

## Context Items

User-defined guidance that shapes AI behavior:

| Type | Purpose | Example |
|------|---------|---------|
| **Values** | Who you want to be | "Family comes first" |
| **Principles** | General guidelines | "Batch similar tasks together" |
| **Intentions** | Goals to achieve | "Clear inbox by end of week" |
| **Reasoning** | How to approach problems | "Start with highest-impact items" |
| **Style** | Communication preferences | "Keep emails concise and friendly" |

Context items can be global (user-level) or scoped to specific spheres/scopes.

---

## Tech Stack

| Layer | Technology |
|-------|------------|
| Frontend | React 18, Vite, React Bootstrap |
| Backend | FastAPI, Python 3.9+ |
| Database | PostgreSQL 15+ (Docker) |
| Auth | Google OAuth 2.0 |
| AI | Anthropic Claude (Sonnet 4.5) |
| Sync | Gmail API, Google Calendar API, Google Drive API |
