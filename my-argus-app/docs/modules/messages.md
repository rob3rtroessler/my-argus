# Messages Module (Email)

## Overview

The Messages module provides a unified inbox for synced Gmail emails. It supports:
- **Gmail Sync** - Fetch emails from connected Gmail accounts
- **Classification** - Assign emails to spheres and scopes
- **Rules** - Auto-classify emails based on sender, subject, etc.
- **History Tracking** - Full audit trail of classification changes

---

## Architecture

### Backend Files

```
backend/
├── routes/
│   ├── messages.py        # Message CRUD + classification endpoints
│   └── rules.py           # Classification rules CRUD + apply
├── services/
│   └── gmail_sync.py      # Gmail API integration
└── queries/
    └── (uses exec.py)
```

### Frontend Files

```
frontend/src/
├── pages/
│   └── MessagesPage.jsx   # Main messages UI
└── services/
    └── api.js             # API client
```

---

## Database Schema

### Messages Table

```sql
CREATE TABLE messages (
    message_id              TEXT NOT NULL,          -- Gmail message ID
    user_id                 BIGINT NOT NULL,
    scope_id                TEXT NOT NULL DEFAULT '_unclassified',
    PRIMARY KEY (user_id, scope_id, message_id),
    
    -- Core content
    thread_id               TEXT,
    subject                 TEXT,
    snippet                 TEXT,
    body_text               TEXT,
    body_html               TEXT,
    
    -- Participants
    from_email              TEXT,
    from_name               TEXT,
    to_emails               TEXT[],
    cc_emails               TEXT[],
    bcc_emails              TEXT[],
    reply_to                TEXT,
    
    -- Gmail state (read-only, synced from Gmail)
    gmail_internal_date     TIMESTAMP,
    gmail_labels            TEXT[],
    gmail_is_unread         BOOLEAN DEFAULT false,
    gmail_is_starred        BOOLEAN DEFAULT false,
    gmail_is_important      BOOLEAN DEFAULT false,
    gmail_is_draft          BOOLEAN DEFAULT false,
    gmail_is_sent           BOOLEAN DEFAULT false,
    gmail_is_trash          BOOLEAN DEFAULT false,
    gmail_is_spam           BOOLEAN DEFAULT false,
    gmail_category          TEXT,
    gmail_raw_headers       JSONB,
    gmail_size_estimate     INTEGER,
    gmail_history_id        TEXT,
    gmail_last_synced       TIMESTAMP,
    
    -- Argus state (user-controlled, independent of Gmail)
    is_read                 BOOLEAN DEFAULT false,
    is_starred              BOOLEAN DEFAULT false,
    is_pinned               BOOLEAN DEFAULT false,
    priority                TEXT DEFAULT 'normal',
    needs_response          BOOLEAN,
    argus_status            TEXT DEFAULT 'inbox',
    archived_at             TIMESTAMP,
    deleted_at              TIMESTAMP,
    
    -- Classification
    sphere_id               TEXT,
    classification_source   TEXT,   -- 'user', 'rule', 'ai'
    classification_confidence FLOAT,
    classified_at           TIMESTAMP,
    classified_by           TEXT,   -- user_id or rule_id
    
    -- Connected account
    connected_account_id    INTEGER,
    
    -- Timestamps
    first_synced_at         TIMESTAMP DEFAULT NOW(),
    last_synced_at          TIMESTAMP,
    updated_at              TIMESTAMP
) PARTITION BY HASH (user_id, scope_id);
```

**Key Design Decisions:**
- **Dual State**: Gmail state (`gmail_*`) is read-only from sync; Argus state (`is_read`, etc.) is user-controlled
- **Partition Key**: `scope_id` enables efficient queries per scope but requires DELETE+INSERT for reclassification
- **Classification Tracking**: `classification_source` and `classified_by` track who/what classified each message

### Classification Rules Table

```sql
CREATE TABLE classification_rules (
    rule_id                 TEXT PRIMARY KEY,
    user_id                 BIGINT NOT NULL,
    
    -- Rule metadata
    name                    TEXT NOT NULL,
    description             TEXT,
    priority                INTEGER DEFAULT 100,
    is_active               BOOLEAN DEFAULT true,
    
    -- Match conditions (all specified conditions must match)
    match_from_email        TEXT,           -- Exact email match
    match_from_domain       TEXT,           -- Domain match (e.g., "company.com")
    match_to_email          TEXT,
    match_subject_contains  TEXT,           -- Substring match
    match_subject_regex     TEXT,           -- Regex match
    match_body_contains     TEXT,
    match_has_attachment    BOOLEAN,
    match_gmail_label       TEXT,           -- Gmail label match
    
    -- Classification to apply
    assign_scope_id         TEXT NOT NULL,
    assign_sphere_id        TEXT,
    
    -- Stats
    times_applied           INTEGER DEFAULT 0,
    last_applied_at         TIMESTAMP,
    
    created_at              TIMESTAMP DEFAULT NOW(),
    updated_at              TIMESTAMP
);
```

---

## API Endpoints

### Messages

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/messages` | List messages with filters |
| GET | `/api/messages/stats` | Get message statistics |
| GET | `/api/messages/{id}` | Get single message with body |
| PATCH | `/api/messages/{id}` | Update read/starred status |
| POST | `/api/messages/{id}/classify` | Classify message (records history) |
| DELETE | `/api/messages/{id}` | Soft/hard delete message |
| POST | `/api/messages/{id}/archive` | Archive message |
| POST | `/api/messages/{id}/restore` | Restore deleted message |
| GET | `/api/messages/{id}/history` | Get classification history |

### Rules

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/api/rules` | List all rules |
| GET | `/api/rules/{id}` | Get single rule |
| POST | `/api/rules` | Create new rule |
| PATCH | `/api/rules/{id}` | Update rule |
| DELETE | `/api/rules/{id}` | Delete rule |
| POST | `/api/rules/apply` | Apply rules to messages |

### Sync

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/accounts/{id}/sync` | Sync emails from one account |
| POST | `/api/accounts/sync-all` | Sync all connected accounts |

---

## Gmail Sync Flow

### 1. Initiate Sync

```javascript
// Quick sync (last 50 emails)
await api.post('/accounts/123/sync', null, { params: { max_results: 50 } });

// Full sync with date range
await api.post('/accounts/123/sync', null, {
  params: { max_results: 500, after_date: '2025-01-01' }
});
```

### 2. Backend Processing

In `gmail_sync.py`:

```python
async def sync_emails_for_account(conn, account_id, user_id, ...):
    # 1. Build Gmail service
    gmail = build_gmail_service(access_token, refresh_token)
    
    # 2. Fetch message IDs with pagination
    results = gmail.users().messages().list(userId="me", q=query)
    
    # 3. Fetch full message for each ID
    for msg_ref in all_message_refs:
        msg = gmail.users().messages().get(userId="me", id=msg_ref["id"], format="full")
        await _store_message(conn, account_id, user_id, msg)
```

### 3. Message Storage with Rule Matching

```python
async def _store_message(conn, account_id, user_id, msg):
    # Check for matching rule BEFORE inserting
    matching_rule = await _find_matching_rule(conn, user_id, from_email, subject, ...)
    
    if matching_rule:
        scope_id = matching_rule["assign_scope_id"]
        classification_source = "rule"
        # Record history
        await run_sql(conn, "INSERT INTO entity_history ...")
    else:
        scope_id = "_unclassified"
    
    # Insert message with classification
    await run_sql(conn, "INSERT INTO messages ...")
```

---

## Classification System

### Manual Classification

```javascript
// Frontend: classify a message
await api.post(`/messages/${messageId}/classify`, {
  scope_id: 'scp_work_projects',
  sphere_id: 'sph_work',
  reason: 'Work-related email'
});
```

Backend records history at scope level:

```python
# Only record when scope changes (not sphere-only changes)
if scope_changed:
    await run_sql(conn, """
        INSERT INTO entity_history (
            user_id, entity_type, entity_id, change_type, field_name,
            old_value, new_value, change_source, changed_by_user_id, change_reason
        ) VALUES (
            %(user_id)s, 'message', %(entity_id)s, 'classified', 'classification',
            %(old_value)s, %(new_value)s, 'user', %(user_id)s, %(reason)s
        )
    """, {
        "old_value": Json({"scope_id": old_scope_id, "sphere_id": old_sphere_id}),
        "new_value": Json({"scope_id": new_scope_id, "sphere_id": new_sphere_id}),
        ...
    })
```

### Rule-Based Classification

Rules are applied:
1. **During sync** - New emails are checked against rules before insertion
2. **On demand** - `POST /api/rules/apply` applies rules to existing messages

```python
def _message_matches_rule(message, rule):
    """Check if message matches all rule conditions (AND logic)."""
    
    if rule["match_from_email"]:
        if from_email != rule["match_from_email"].lower():
            return False
    
    if rule["match_from_domain"]:
        if not from_email.endswith("@" + domain):
            return False
    
    if rule["match_subject_contains"]:
        if rule["match_subject_contains"].lower() not in subject:
            return False
    
    # ... more conditions
    
    return True  # All conditions matched
```

### Partition Key Handling

Since `scope_id` is part of the partition key, reclassification requires DELETE + INSERT:

```python
if scope_changed:
    # Delete from old partition
    await run_sql(conn, """
        DELETE FROM messages 
        WHERE message_id = %(id)s AND user_id = %(user_id)s AND scope_id = %(old_scope)s
    """)
    
    # Update message dict with new classification
    msg["scope_id"] = new_scope_id
    msg["classification_source"] = "user"
    
    # Insert into new partition
    await run_sql(conn, "INSERT INTO messages (...) VALUES (...)", msg)
```

---

## Frontend UI

### MessagesPage Structure

```
┌─────────────────────────────────────────────────────────────────┐
│ HEADER BAR                                                      │
│ [All] [Unread]    [Search...]    [Sync ▾] [Rules] [⋮ More]     │
├──────────────────────┬──────────────────────────────────────────┤
│ MESSAGE LIST         │ MESSAGE DETAIL                          │
│                      │                                          │
│ ● Sender Name        │ From: sender@example.com                │
│   Subject line...    │ To: you@example.com                     │
│   Snippet preview    │ Feb 1, 2026 2:30 PM                     │
│   [Scope Label]      │                                          │
│                      │ Subject: Important Update                │
│ ○ Another Sender     │                                          │
│   Another subject    │ ┌────────────────────────────────┐      │
│   More preview...    │ │ [Sphere] / [Scope]  [History]  │      │
│                      │ │ Priority: Normal    [⚙ Rule]   │      │
│                      │ └────────────────────────────────┘      │
│                      │                                          │
│                      │ Email body content here...               │
│                      │                                          │
│                      │ [Reply] [Open Gmail] [Archive] [Delete] │
└──────────────────────┴──────────────────────────────────────────┘
```

### Key Components

**Message List Item:**
- Bold sender + dot indicator for unread
- Scope/sphere label pill
- Timestamp

**Message Detail:**
- Sender/recipient info
- Subject
- **Context Bar**: Scope dropdown, sphere dropdown, history button, rule button, priority badge
- Email body (HTML or plaintext)
- Action buttons

**Modals:**
- **Sync Modal**: Date range, max results, account selector
- **Rules Modal**: List rules, create/edit rule form
- **History Modal**: Classification change timeline

---

## Classification History

### Viewing History

```javascript
// Fetch history for a message
const response = await api.get(`/messages/${messageId}/history`);
// Returns: { message_id, history: [...] }
```

### History Entry Structure

```json
{
  "history_id": 123,
  "change_type": "classified",
  "field_name": "classification",
  "old_value": { "scope_id": "_unclassified", "sphere_id": null },
  "new_value": { "scope_id": "scp_work", "sphere_id": "sph_work" },
  "change_source": "user",
  "change_reason": "Work-related email",
  "created_at": "2026-02-01T15:30:00Z"
}
```

### Change Sources

| Source | When Used |
|--------|-----------|
| `user` | Manual classification via UI |
| `rule` | Classification rule applied |
| `ai` | (Future) Argus AI classification |
| `gmail_sync` | Initial sync from Gmail |

---

## Rules Configuration

### Creating a Rule

```javascript
await api.post('/rules', {
  name: "LinkedIn Job Alerts",
  match_from_email: "jobalerts-noreply@linkedin.com",
  assign_scope_id: "scp_careers_job_search",
  assign_sphere_id: "sph_careers",
  priority: 100,
  is_active: true
});
```

### Rule Priority

Rules are evaluated in priority order (lower number = higher priority):
- Priority 1: Most specific rules
- Priority 100: Default rules
- First matching rule wins

### Applying Rules

```javascript
// Apply to unclassified messages only
await api.post('/rules/apply', null, {
  params: { apply_to_unclassified_only: true }
});

// Apply to specific messages
await api.post('/rules/apply', {
  message_ids: ['msg1', 'msg2', 'msg3']
});
```

---

## State Management

### Gmail State vs Argus State

| Gmail State | Argus State | Notes |
|-------------|-------------|-------|
| `gmail_is_unread` | `is_read` | Argus tracks independently |
| `gmail_is_starred` | `is_starred` | Argus tracks independently |
| `gmail_is_trash` | `deleted_at` | Soft delete in Argus |
| `gmail_labels` | `scope_id`, `sphere_id` | Argus classification |

**Why separate?**
- Gmail state reflects what's in Gmail (read-only)
- Argus state allows local modifications without syncing back
- Future: two-way sync can reconcile states

### Status Flow

```
New Email (Gmail Sync)
    ↓
scope_id = '_unclassified' (or rule-assigned)
argus_status = 'inbox'
    ↓
User classifies → scope_id = 'scp_xxx'
    ↓
User archives → argus_status = 'archived', archived_at = NOW()
    ↓
User deletes → argus_status = 'deleted', deleted_at = NOW()
```

---

## Future Enhancements

1. **AI Classification** - Use Argus AI to suggest classifications
2. **Two-Way Sync** - Push Argus changes back to Gmail labels
3. **Thread View** - Group messages by conversation thread
4. **Quick Reply** - Compose and send replies from Argus
5. **Attachment Handling** - Preview and download attachments
6. **Smart Priority** - AI-driven priority based on sender/content
