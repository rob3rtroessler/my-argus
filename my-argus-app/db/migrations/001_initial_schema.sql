-- Migration 001: Initial Schema
-- Converts Databricks Unity Catalog schema to PostgreSQL
-- 
-- Run with: psql -U argus -d argus -f 001_initial_schema.sql

-- ============================================================================
-- USERS SCHEMA
-- ============================================================================

CREATE TABLE IF NOT EXISTS users (
    user_id             BIGSERIAL PRIMARY KEY,
    username            TEXT NOT NULL UNIQUE,
    primary_email       TEXT NOT NULL,
    display_name        TEXT,
    avatar_url          TEXT,
    timezone            TEXT DEFAULT 'America/New_York',
    preferences         JSONB,           -- UI prefs, theme, AI config
    is_active           BOOLEAN DEFAULT true,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    last_login_at       TIMESTAMP
);

CREATE TABLE IF NOT EXISTS user_email_accounts (
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    account_id          TEXT NOT NULL,   -- personal, work, harvard, etc.
    email               TEXT NOT NULL,
    token_path          TEXT,            -- Path to OAuth token file
    is_primary          BOOLEAN DEFAULT false,
    is_active           BOOLEAN DEFAULT true,
    sync_enabled        BOOLEAN DEFAULT true,
    last_sync_at        TIMESTAMP,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (user_id, account_id)
);

-- ============================================================================
-- SPHERES & SCOPES SCHEMA
-- ============================================================================

CREATE TABLE IF NOT EXISTS spheres (
    sphere_id           TEXT PRIMARY KEY,
    name                TEXT NOT NULL,
    description         TEXT,
    color               TEXT,
    icon                TEXT,
    ai_principles       JSONB,           -- AI behavioral guidelines
    ai_voice            JSONB,           -- tone, formality, style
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
    full_name           TEXT,            -- "Sphere/Scope" for display
    description         TEXT,
    color               TEXT,
    icon                TEXT,
    ai_principles       JSONB,           -- scope-specific AI guidelines
    ai_voice            JSONB,           -- scope-specific tone/style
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

CREATE TABLE IF NOT EXISTS related_spheres (
    sphere_id           TEXT NOT NULL REFERENCES spheres(sphere_id),
    related_sphere_id   TEXT NOT NULL REFERENCES spheres(sphere_id),
    relationship_type   TEXT CHECK (relationship_type IN ('related', 'overlaps', 'depends_on')),
    notes               TEXT,
    created_by          BIGINT REFERENCES users(user_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (sphere_id, related_sphere_id)
);

CREATE TABLE IF NOT EXISTS related_scopes (
    scope_id            TEXT NOT NULL REFERENCES scopes(scope_id),
    related_scope_id    TEXT NOT NULL REFERENCES scopes(scope_id),
    relationship_type   TEXT CHECK (relationship_type IN ('related', 'overlaps', 'depends_on', 'blocks')),
    notes               TEXT,
    created_by          BIGINT REFERENCES users(user_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (scope_id, related_scope_id)
);

CREATE TABLE IF NOT EXISTS scope_sphere_relations (
    scope_id            TEXT NOT NULL REFERENCES scopes(scope_id),
    sphere_id           TEXT NOT NULL REFERENCES spheres(sphere_id),
    relationship_type   TEXT CHECK (relationship_type IN ('related', 'contributes_to', 'impacts')),
    notes               TEXT,
    created_by          BIGINT REFERENCES users(user_id),
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (scope_id, sphere_id)
);

-- ============================================================================
-- TASKS SCHEMA
-- ============================================================================

CREATE TABLE IF NOT EXISTS tasks (
    task_id             BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Content
    title               TEXT NOT NULL,
    description         TEXT,
    
    -- Status & Priority
    status              TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'in_progress', 'completed', 'cancelled')),
    priority            TEXT CHECK (priority IN ('low', 'medium', 'high', 'urgent')),
    estimated_minutes   INTEGER,
    energy_level        TEXT CHECK (energy_level IN ('high_focus', 'medium', 'low_energy')),
    
    -- Classification
    sphere_id           TEXT REFERENCES spheres(sphere_id),
    scope_id            TEXT REFERENCES scopes(scope_id),
    
    -- Scheduling
    due_date            DATE,
    scheduled_start     TIMESTAMP,
    scheduled_end       TIMESTAMP,
    recurrence_rule     TEXT,            -- RRULE for recurring tasks
    
    -- Dependencies
    parent_task_id      BIGINT REFERENCES tasks(task_id),
    blocked_by_task_ids JSONB,           -- array of task_ids
    
    -- Related items
    related_message_ids JSONB,           -- array of gmail message_ids
    related_note_ids    JSONB,           -- array of note IDs
    related_event_ids   JSONB,           -- array of calendar event IDs
    
    -- AI & Optimization
    ai_generated        BOOLEAN DEFAULT false,
    ai_reasoning        TEXT,            -- Current/latest AI reasoning
    optimization_status TEXT CHECK (optimization_status IN ('manual_init', 'ai_optimized', 'manual_override', 'ai_acknowledged')),
    reasoning_history   JSONB,           -- array of all changes
    last_ai_optimization_at TIMESTAMP,
    
    -- Metadata
    tags                JSONB,           -- array of tags
    source              TEXT,            -- manual, email, calendar, ai
    source_id           TEXT,            -- ID in source system
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    completed_at        TIMESTAMP
);

-- Index for common queries
CREATE INDEX IF NOT EXISTS idx_tasks_user_id ON tasks(user_id);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status);
CREATE INDEX IF NOT EXISTS idx_tasks_scope_id ON tasks(scope_id);
CREATE INDEX IF NOT EXISTS idx_tasks_due_date ON tasks(due_date);

-- ============================================================================
-- ARGUS AI DECISIONS SCHEMA
-- ============================================================================

CREATE TABLE IF NOT EXISTS runs (
    run_id              TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Status
    status              TEXT DEFAULT 'active' CHECK (status IN ('active', 'processing', 'completed', 'failed')),
    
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
    ai_model            TEXT,
    prompt_tokens       INTEGER,
    completion_tokens   INTEGER,
    total_tokens        INTEGER,
    estimated_cost_usd  DECIMAL(10, 6),
    ai_response_time_ms INTEGER,
    
    -- Error handling
    error_message       TEXT,
    
    -- Audit
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_runs_user_id ON runs(user_id);
CREATE INDEX IF NOT EXISTS idx_runs_status ON runs(status);

CREATE TABLE IF NOT EXISTS responses (
    response_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Raw response
    raw_response        JSONB,
    
    -- Extracted summary
    session_summary     TEXT,
    warnings            TEXT[],          -- Postgres native array
    decision_count      INTEGER DEFAULT 0,
    
    -- Timing
    received_at         TIMESTAMP,
    parsed_at           TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_responses_run_id ON responses(run_id);

CREATE TABLE IF NOT EXISTS decisions (
    decision_id         TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL REFERENCES runs(run_id),
    response_id         TEXT NOT NULL REFERENCES responses(response_id),
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Decision details
    action              TEXT NOT NULL CHECK (action IN ('optimize', 'create', 'archive')),
    entity_type         TEXT NOT NULL CHECK (entity_type IN ('task', 'event', 'message', 'note', 'sphere', 'scope')),
    entity_id           TEXT,            -- null for create actions
    scope_id            TEXT REFERENCES scopes(scope_id),
    
    -- AI reasoning
    certainty           DECIMAL(3, 2) CHECK (certainty >= 0 AND certainty <= 1),
    reasoning_summary   TEXT,
    
    -- Proposed entity (full JSON)
    proposed_entity     JSONB,
    
    -- Changes (array of field/from/to)
    changes             JSONB,
    
    -- User response
    user_action         TEXT DEFAULT 'pending' CHECK (user_action IN ('pending', 'accepted', 'rejected', 'modified')),
    user_modified_entity JSONB,
    user_feedback       TEXT,
    actioned_at         TIMESTAMP,
    
    -- Applied tracking
    applied             BOOLEAN DEFAULT false,
    applied_at          TIMESTAMP,
    
    -- Audit
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_decisions_run_id ON decisions(run_id);
CREATE INDEX IF NOT EXISTS idx_decisions_user_action ON decisions(user_action);
CREATE INDEX IF NOT EXISTS idx_decisions_entity_id ON decisions(entity_id);

-- ============================================================================
-- MESSAGES SCHEMA (Gmail)
-- ============================================================================

CREATE TABLE IF NOT EXISTS messages (
    message_id          TEXT PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    account_id          TEXT NOT NULL,
    thread_id           TEXT,
    
    -- Content
    subject             TEXT,
    snippet             TEXT,
    body_text           TEXT,
    body_html           TEXT,
    
    -- Participants
    from_email          TEXT,
    from_name           TEXT,
    to_emails           TEXT[],
    cc_emails           TEXT[],
    bcc_emails          TEXT[],
    
    -- Classification
    sphere_id           TEXT REFERENCES spheres(sphere_id),
    scope_id            TEXT REFERENCES scopes(scope_id),
    labels              TEXT[],
    
    -- Flags
    is_read             BOOLEAN DEFAULT false,
    is_starred          BOOLEAN DEFAULT false,
    is_important        BOOLEAN DEFAULT false,
    is_draft            BOOLEAN DEFAULT false,
    is_sent             BOOLEAN DEFAULT false,
    is_trash            BOOLEAN DEFAULT false,
    is_spam             BOOLEAN DEFAULT false,
    
    -- AI
    ai_summary          TEXT,
    ai_action_items     JSONB,
    ai_sentiment        TEXT,
    
    -- Timestamps
    internal_date       TIMESTAMP,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    synced_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_messages_user_id ON messages(user_id);
CREATE INDEX IF NOT EXISTS idx_messages_thread_id ON messages(thread_id);
CREATE INDEX IF NOT EXISTS idx_messages_internal_date ON messages(internal_date);

-- ============================================================================
-- HELPER VIEWS
-- ============================================================================

-- User's spheres with role
CREATE OR REPLACE VIEW v_user_spheres AS
SELECT 
    sm.user_id,
    sm.role,
    s.sphere_id,
    s.name,
    s.description,
    s.color,
    s.icon,
    s.ai_priority_weight,
    s.gmail_label_name
FROM sphere_members sm
JOIN spheres s ON sm.sphere_id = s.sphere_id
WHERE s.is_archived = false;

-- User's scopes with sphere info
CREATE OR REPLACE VIEW v_user_scopes AS
SELECT 
    scm.user_id,
    scm.role,
    sc.scope_id,
    sc.name as scope_name,
    sc.full_name,
    sc.description,
    sc.color,
    sc.icon,
    sc.ai_priority_weight,
    sc.gmail_label_name,
    sp.sphere_id,
    sp.name as sphere_name,
    sp.color as sphere_color
FROM scope_members scm
JOIN scopes sc ON scm.scope_id = sc.scope_id
JOIN spheres sp ON sc.sphere_id = sp.sphere_id
WHERE sc.is_archived = false;

-- Run summary with decisions
CREATE OR REPLACE VIEW v_run_summary AS
SELECT 
    r.run_id,
    r.user_id,
    r.status,
    r.started_at,
    r.completed_at,
    r.task_count,
    r.optimization_count,
    r.ai_model,
    r.total_tokens,
    r.estimated_cost_usd,
    r.ai_response_time_ms,
    resp.session_summary,
    resp.decision_count,
    COUNT(CASE WHEN d.user_action = 'accepted' THEN 1 END) as accepted_count,
    COUNT(CASE WHEN d.user_action = 'rejected' THEN 1 END) as rejected_count,
    COUNT(CASE WHEN d.user_action = 'pending' THEN 1 END) as pending_count,
    COUNT(CASE WHEN d.applied = true THEN 1 END) as applied_count
FROM runs r
LEFT JOIN responses resp ON r.run_id = resp.run_id
LEFT JOIN decisions d ON r.run_id = d.run_id
GROUP BY r.run_id, r.user_id, r.status, r.started_at, r.completed_at,
         r.task_count, r.optimization_count, r.ai_model, r.total_tokens,
         r.estimated_cost_usd, r.ai_response_time_ms, resp.session_summary, resp.decision_count;

-- Pending decisions
CREATE OR REPLACE VIEW v_pending_decisions AS
SELECT 
    d.*,
    resp.session_summary,
    r.started_at as run_started_at
FROM decisions d
JOIN responses resp ON d.response_id = resp.response_id
JOIN runs r ON d.run_id = r.run_id
WHERE d.user_action = 'pending'
ORDER BY d.created_at DESC;

-- ============================================================================
-- TRIGGER: Auto-update updated_at
-- ============================================================================

CREATE OR REPLACE FUNCTION update_updated_at_column()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ language 'plpgsql';

-- Apply to tables with updated_at
CREATE TRIGGER update_users_updated_at BEFORE UPDATE ON users
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_spheres_updated_at BEFORE UPDATE ON spheres
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_scopes_updated_at BEFORE UPDATE ON scopes
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_tasks_updated_at BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_runs_updated_at BEFORE UPDATE ON runs
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- Done!
SELECT 'Migration 001 complete!' as status;
