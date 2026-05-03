-- =============================================================================
-- Argus Database Schema
-- =============================================================================
-- Complete schema for fresh installation
-- Run with: docker exec -i argus-postgres psql -U argus -d argus < db/schema.sql
-- =============================================================================

-- ============================================================================
-- USERS
-- ============================================================================

CREATE TABLE IF NOT EXISTS users (
    user_id             BIGSERIAL PRIMARY KEY,
    username            TEXT NOT NULL UNIQUE,
    primary_email       TEXT NOT NULL,
    display_name        TEXT,
    avatar_url          TEXT,
    timezone            TEXT DEFAULT 'America/New_York',
    preferences         JSONB,
    is_active           BOOLEAN DEFAULT true,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_login_at       TIMESTAMP
);

-- Insert default user for single-user mode
INSERT INTO users (user_id, username, primary_email, display_name)
VALUES (1, 'developer', 'developer@local', 'Developer')
ON CONFLICT (user_id) DO NOTHING;

-- ============================================================================
-- CONNECTED ACCOUNTS (Google OAuth)
-- ============================================================================

CREATE TABLE IF NOT EXISTS connected_accounts (
    id                  BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    provider            TEXT NOT NULL DEFAULT 'google',
    provider_account_id TEXT NOT NULL,
    email               TEXT NOT NULL,
    display_name        TEXT,
    access_token        TEXT,
    refresh_token       TEXT,
    token_expires_at    TIMESTAMP,
    scopes              TEXT[],
    is_primary          BOOLEAN DEFAULT false,
    sync_gmail          BOOLEAN DEFAULT true,
    sync_calendar       BOOLEAN DEFAULT true,
    last_gmail_sync_at  TIMESTAMP,
    last_calendar_sync_at TIMESTAMP,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(user_id, provider, provider_account_id)
);

-- ============================================================================
-- SPHERES & SCOPES (Life Domains & Projects)
-- ============================================================================

CREATE TABLE IF NOT EXISTS spheres (
    sphere_id           TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    description         TEXT,
    color               TEXT,
    icon                TEXT,
    ai_principles       JSONB,
    ai_voice            JSONB,
    ai_priority_weight  DOUBLE PRECISION DEFAULT 1.0,
    gmail_label_name    TEXT,
    created_by          BIGINT NOT NULL REFERENCES users(user_id),
    is_archived         BOOLEAN DEFAULT false,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS sphere_members (
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    sphere_id           TEXT NOT NULL REFERENCES spheres(sphere_id),
    role                TEXT NOT NULL CHECK (role IN ('owner', 'editor', 'viewer')),
    invited_by          BIGINT REFERENCES users(user_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, sphere_id)
);

CREATE TABLE IF NOT EXISTS scopes (
    scope_id            TEXT PRIMARY KEY,
    sphere_id           TEXT NOT NULL REFERENCES spheres(sphere_id),
    name                TEXT NOT NULL,
    full_name           TEXT,
    description         TEXT,
    color               TEXT,
    icon                TEXT,
    ai_principles       JSONB,
    ai_voice            JSONB,
    ai_priority_weight  DOUBLE PRECISION DEFAULT 1.0,
    gmail_label_name    TEXT,
    created_by          BIGINT NOT NULL REFERENCES users(user_id),
    is_archived         BOOLEAN DEFAULT false,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS scope_members (
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    scope_id            TEXT NOT NULL REFERENCES scopes(scope_id),
    role                TEXT NOT NULL CHECK (role IN ('owner', 'editor', 'viewer')),
    invited_by          BIGINT REFERENCES users(user_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, scope_id)
);

-- ============================================================================
-- TASKS
-- ============================================================================

CREATE TABLE IF NOT EXISTS tasks (
    task_id             TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    scope_id            TEXT DEFAULT '_unclassified',
    sphere_id           TEXT,
    
    -- Content
    title               TEXT NOT NULL,
    description         TEXT,
    
    -- Status & Priority
    status              TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_progress', 'blocked', 'completed', 'cancelled')),
    priority            TEXT DEFAULT 'medium' CHECK (priority IN ('low', 'medium', 'high', 'urgent')),
    energy_level        TEXT CHECK (energy_level IN ('low', 'medium', 'high')),
    estimated_minutes   INTEGER,
    
    -- Scheduling
    due_date            TIMESTAMP,
    scheduled_start     TIMESTAMP,
    scheduled_end       TIMESTAMP,
    recurrence_rule     TEXT,
    
    -- Dependencies & Relations
    parent_task_id      TEXT,
    blocked_by_task_ids TEXT[],
    related_message_ids TEXT[],
    related_note_ids    TEXT[],
    related_event_ids   TEXT[],
    tags                TEXT[],
    
    -- AI & Optimization
    ai_generated        BOOLEAN DEFAULT false,
    ai_reasoning        TEXT,
    optimization_status TEXT DEFAULT 'manual_init',
    ai_suggested_priority TEXT,
    ai_suggested_due_date TIMESTAMP,
    ai_suggested_scope_id TEXT,
    ai_suggested_sphere_id TEXT,
    ai_breakdown        JSONB,
    last_ai_optimization_at TIMESTAMP,
    
    -- Source tracking
    source              TEXT,
    source_id           TEXT,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at        TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tasks_user_scope ON tasks(user_id, scope_id);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_tasks_due_date ON tasks(due_date);

-- ============================================================================
-- EVENTS
-- ============================================================================

CREATE TABLE IF NOT EXISTS events (
    event_id            TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    scope_id            TEXT DEFAULT '_unclassified',
    sphere_id           TEXT,
    
    -- Content
    title               TEXT NOT NULL,
    description         TEXT,
    location            TEXT,
    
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
    gcal_attendees      JSONB,
    
    -- AI
    ai_generated        BOOLEAN DEFAULT false,
    ai_reasoning        TEXT,
    optimization_status TEXT DEFAULT 'manual_init',
    ai_suggested_scope_id TEXT,
    ai_suggested_sphere_id TEXT,
    argus_status        TEXT DEFAULT 'pending',
    
    -- Source tracking
    source              TEXT,
    source_id           TEXT,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_events_user_scope ON events(user_id, scope_id);
CREATE INDEX IF NOT EXISTS idx_events_start_time ON events(start_time);
CREATE INDEX IF NOT EXISTS idx_events_gcal_id ON events(gcal_id);

-- ============================================================================
-- MESSAGES (Gmail)
-- ============================================================================

CREATE TABLE IF NOT EXISTS messages (
    message_id          TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    account_id          TEXT NOT NULL,
    thread_id           TEXT,
    scope_id            TEXT DEFAULT '_unclassified',
    sphere_id           TEXT,
    
    -- Content
    subject             TEXT,
    snippet             TEXT,
    body_text           TEXT,
    body_html           TEXT,
    
    -- Participants
    from_email          TEXT,
    from_name           TEXT,
    to_emails           TEXT[],
    to_names            TEXT[],
    cc_emails           TEXT[],
    cc_names            TEXT[],
    bcc_emails          TEXT[],
    
    -- Labels & Flags
    labels              TEXT[],
    is_read             BOOLEAN DEFAULT false,
    is_starred          BOOLEAN DEFAULT false,
    is_important        BOOLEAN DEFAULT false,
    is_draft            BOOLEAN DEFAULT false,
    is_trash            BOOLEAN DEFAULT false,
    is_spam             BOOLEAN DEFAULT false,
    gmail_is_sent       BOOLEAN DEFAULT false,
    
    -- AI
    ai_summary          TEXT,
    ai_action_items     JSONB,
    ai_sentiment        TEXT,
    ai_priority         TEXT,
    draft_response      TEXT,
    
    -- Timestamps
    internal_date       TIMESTAMP,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    synced_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_messages_user_id ON messages(user_id);
CREATE INDEX IF NOT EXISTS idx_messages_thread_id ON messages(thread_id);
CREATE INDEX IF NOT EXISTS idx_messages_internal_date ON messages(internal_date);
CREATE INDEX IF NOT EXISTS idx_messages_scope_id ON messages(scope_id);

-- ============================================================================
-- NOTES
-- ============================================================================

CREATE TABLE IF NOT EXISTS notes (
    note_id             TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    scope_id            TEXT DEFAULT '_unclassified',
    sphere_id           TEXT,
    
    title               TEXT,
    content             TEXT,
    tags                TEXT[],
    
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- LINKED DOCUMENTS (Google Docs/Sheets)
-- ============================================================================

CREATE TABLE IF NOT EXISTS linked_documents (
    id                  TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Google Drive info
    google_doc_id       TEXT NOT NULL,
    google_doc_name     TEXT NOT NULL,
    google_doc_type     TEXT,
    google_doc_url      TEXT,
    
    -- Classification
    scope_id            TEXT,
    sphere_id           TEXT,
    
    -- Settings
    include_in_context  BOOLEAN DEFAULT true,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    archived_at         TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_linked_documents_user ON linked_documents(user_id);

-- ============================================================================
-- CONTEXT ITEMS (Values, Principles, Intentions, Reasoning, Style)
-- ============================================================================

CREATE TABLE IF NOT EXISTS context_items (
    id                  TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Type: value > principle > intention > reasoning > style
    type                TEXT NOT NULL CHECK (type IN ('value', 'principle', 'intention', 'reasoning', 'style')),
    
    -- Content
    title               TEXT NOT NULL,
    content             TEXT,
    examples            TEXT[],
    
    -- Scope assignment (empty = global)
    scope_ids           TEXT[],
    
    -- Ordering & status
    priority            INTEGER DEFAULT 0,
    is_active           BOOLEAN DEFAULT true,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_context_items_user_type ON context_items(user_id, type);

-- ============================================================================
-- CLASSIFICATION RULES
-- ============================================================================

CREATE TABLE IF NOT EXISTS classification_rules (
    rule_id             TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Rule definition
    name                TEXT NOT NULL,
    description         TEXT,
    rule_type           TEXT NOT NULL CHECK (rule_type IN ('email_sender', 'email_domain', 'email_subject', 'email_label', 'keyword')),
    pattern             TEXT NOT NULL,
    
    -- Target classification
    target_scope_id     TEXT,
    target_sphere_id    TEXT,
    
    -- Settings
    priority            INTEGER DEFAULT 0,
    is_active           BOOLEAN DEFAULT true,
    auto_apply          BOOLEAN DEFAULT true,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ============================================================================
-- ARGUS AI - RUNS & DECISIONS
-- ============================================================================

CREATE TABLE IF NOT EXISTS runs (
    run_id              TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    status              TEXT DEFAULT 'active' CHECK (status IN ('active', 'processing', 'completed', 'failed')),
    
    started_at          TIMESTAMP,
    completed_at        TIMESTAMP,
    
    input_context       JSONB,
    
    task_count          INTEGER DEFAULT 0,
    event_count         INTEGER DEFAULT 0,
    message_count       INTEGER DEFAULT 0,
    optimization_count  INTEGER DEFAULT 0,
    
    ai_model            TEXT,
    prompt_tokens       INTEGER,
    completion_tokens   INTEGER,
    total_tokens        INTEGER,
    estimated_cost_usd  DECIMAL(10, 6),
    ai_response_time_ms INTEGER,
    
    error_message       TEXT,
    
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS responses (
    response_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    raw_response        JSONB,
    session_summary     TEXT,
    warnings            TEXT[],
    decision_count      INTEGER DEFAULT 0,
    
    received_at         TIMESTAMP,
    parsed_at           TIMESTAMP,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS decisions (
    decision_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    response_id         TEXT NOT NULL REFERENCES responses(response_id),
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    action              TEXT NOT NULL CHECK (action IN ('optimize', 'create', 'archive', 'draft_response', 'extract_tasks', 'flag_message', 'create_event')),
    entity_type         TEXT NOT NULL CHECK (entity_type IN ('task', 'event', 'message', 'note', 'sphere', 'scope')),
    entity_id           TEXT,
    scope_id            TEXT,
    
    certainty           DECIMAL(3, 2) CHECK (certainty >= 0 AND certainty <= 1),
    reasoning_summary   TEXT,
    
    proposed_entity     JSONB,
    changes             JSONB,
    
    user_action         TEXT DEFAULT 'pending' CHECK (user_action IN ('pending', 'accepted', 'rejected', 'modified')),
    user_modified_entity JSONB,
    user_feedback       TEXT,
    actioned_at         TIMESTAMP,
    
    applied             BOOLEAN DEFAULT false,
    applied_at          TIMESTAMP,
    
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_decisions_user_action ON decisions(user_action);

-- ============================================================================
-- ENTITY CHANGELOG (Audit Trail)
-- ============================================================================

CREATE TABLE IF NOT EXISTS bronze_entity_changelog (
    changelog_id        BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    entity_type         TEXT NOT NULL,
    entity_id           TEXT NOT NULL,
    
    change_source       TEXT NOT NULL,
    change_action       TEXT NOT NULL,
    changes             JSONB,
    
    decision_id         TEXT,
    run_id              TEXT,
    
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_changelog_entity ON bronze_entity_changelog(entity_type, entity_id);
CREATE INDEX IF NOT EXISTS idx_changelog_user ON bronze_entity_changelog(user_id);

-- ============================================================================
-- HELPER FUNCTION: Auto-update updated_at
-- ============================================================================

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Apply triggers
DROP TRIGGER IF EXISTS update_users_updated_at ON users;
CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_spheres_updated_at ON spheres;
CREATE TRIGGER update_spheres_updated_at BEFORE UPDATE ON spheres
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_scopes_updated_at ON scopes;
CREATE TRIGGER update_scopes_updated_at BEFORE UPDATE ON scopes
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_tasks_updated_at ON tasks;
CREATE TRIGGER update_tasks_updated_at BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_events_updated_at ON events;
CREATE TRIGGER update_events_updated_at BEFORE UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

DROP TRIGGER IF EXISTS update_runs_updated_at ON runs;
CREATE TRIGGER update_runs_updated_at BEFORE UPDATE ON runs
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================================================================
-- DONE
-- ============================================================================

SELECT 'Argus schema created successfully!' as status;
