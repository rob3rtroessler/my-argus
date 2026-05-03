-- Migration 005: Partitioned Entity Tables with Full Reasoning Chain Support
-- 
-- This migration:
-- 1. Recreates entity tables (messages, tasks, events, notes) with composite HASH partitioning
--    by (user_id, scope_id) for optimal query performance on scope-filtered queries
-- 2. scope_id is NOT NULL with default '_unclassified' to support partitioning
-- 3. Adds entity_relationships for universal many-to-many linking
-- 4. Adds entity_history for full audit trail
-- 5. Creates optimized indexes for (user_id, sphere_id, scope_id) queries
--
-- Note: scope_id is part of the primary key and cannot be NULL. Unclassified items
-- use the special value '_unclassified' which can be filtered/excluded as needed.
--
-- Run with: psql -U argus -d argus -f 005_partitioned_entities.sql

-- ============================================================================
-- BACKUP EXISTING DATA (if any)
-- ============================================================================

-- Create backup tables (will fail silently if source tables don't exist)
DO $$
BEGIN
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'messages') THEN
        EXECUTE 'CREATE TABLE IF NOT EXISTS _backup_messages AS SELECT * FROM messages';
        RAISE NOTICE 'Backed up messages table';
    END IF;
    
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'tasks') THEN
        EXECUTE 'CREATE TABLE IF NOT EXISTS _backup_tasks AS SELECT * FROM tasks';
        RAISE NOTICE 'Backed up tasks table';
    END IF;
    
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'events') THEN
        EXECUTE 'CREATE TABLE IF NOT EXISTS _backup_events AS SELECT * FROM events';
        RAISE NOTICE 'Backed up events table';
    END IF;
    
    IF EXISTS (SELECT FROM information_schema.tables WHERE table_name = 'notes') THEN
        EXECUTE 'CREATE TABLE IF NOT EXISTS _backup_notes AS SELECT * FROM notes';
        RAISE NOTICE 'Backed up notes table';
    END IF;
END $$;

-- ============================================================================
-- DROP OLD TABLES (will recreate with partitioning)
-- ============================================================================

DROP TABLE IF EXISTS messages CASCADE;
DROP TABLE IF EXISTS tasks CASCADE;
DROP TABLE IF EXISTS events CASCADE;
DROP TABLE IF EXISTS notes CASCADE;

-- ============================================================================
-- MESSAGES TABLE (Partitioned by user_id, scope_id)
-- ============================================================================

CREATE TABLE messages (
    -- Primary key includes partition keys (required by PostgreSQL)
    message_id          TEXT NOT NULL,
    user_id             BIGINT NOT NULL,
    scope_id            TEXT NOT NULL DEFAULT '_unclassified',  -- Partition key, required
    PRIMARY KEY (user_id, scope_id, message_id),
    
    -- Connected account
    connected_account_id INTEGER,
    
    -- ═══════════════════════════════════════════════════════════════
    -- GMAIL ORIGINAL DATA (immutable after sync)
    -- ═══════════════════════════════════════════════════════════════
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
    reply_to            TEXT,
    
    -- Gmail metadata
    gmail_internal_date TIMESTAMP,
    gmail_raw_headers   JSONB,
    gmail_size_estimate INTEGER,
    gmail_history_id    TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- GMAIL STATE (what Gmail currently shows)
    -- ═══════════════════════════════════════════════════════════════
    gmail_labels        TEXT[],
    gmail_is_unread     BOOLEAN DEFAULT true,
    gmail_is_starred    BOOLEAN DEFAULT false,
    gmail_is_important  BOOLEAN DEFAULT false,
    gmail_is_draft      BOOLEAN DEFAULT false,
    gmail_is_sent       BOOLEAN DEFAULT false,
    gmail_is_trash      BOOLEAN DEFAULT false,
    gmail_is_spam       BOOLEAN DEFAULT false,
    gmail_category      TEXT,
    gmail_last_synced   TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- ARGUS STATE (our working state)
    -- ═══════════════════════════════════════════════════════════════
    sphere_id           TEXT,
    -- Note: scope_id is above as part of primary key / partition key
    
    -- Argus status lifecycle
    argus_status        TEXT DEFAULT 'inbox',
    is_read             BOOLEAN DEFAULT false,
    is_starred          BOOLEAN DEFAULT false,
    is_pinned           BOOLEAN DEFAULT false,
    priority            TEXT DEFAULT 'normal',
    needs_response      BOOLEAN DEFAULT false,
    response_due_date   TIMESTAMP,
    
    -- Soft delete / archive
    archived_at         TIMESTAMP,
    deleted_at          TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION
    -- ═══════════════════════════════════════════════════════════════
    classification_source   TEXT,
    classification_confidence DECIMAL(3,2),
    classified_at           TIMESTAMP,
    classified_by           TEXT,
    
    ai_suggested_sphere_id  TEXT,
    ai_suggested_scope_id   TEXT,
    ai_suggested_priority   TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- AI-GENERATED CONTENT
    -- ═══════════════════════════════════════════════════════════════
    ai_summary              TEXT,
    ai_action_items         JSONB,
    ai_sentiment            TEXT,
    ai_key_dates            JSONB,
    ai_entities             JSONB,
    
    -- ═══════════════════════════════════════════════════════════════
    -- PROVENANCE
    -- ═══════════════════════════════════════════════════════════════
    created_by_decision_id  TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- TIMESTAMPS
    -- ═══════════════════════════════════════════════════════════════
    first_synced_at     TIMESTAMP DEFAULT NOW(),
    last_synced_at      TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW(),
    
    -- Constraints
    CONSTRAINT messages_valid_argus_status CHECK (argus_status IN ('inbox', 'triaged', 'actioned', 'archived', 'deleted')),
    CONSTRAINT messages_valid_priority CHECK (priority IN ('urgent', 'high', 'normal', 'low')),
    CONSTRAINT messages_valid_classification_source CHECK (classification_source IN ('rule', 'ai', 'user', 'pending', NULL))
) PARTITION BY HASH (user_id, scope_id);

-- Create 8 partitions for messages
CREATE TABLE messages_p0 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE messages_p1 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE messages_p2 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE messages_p3 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE messages_p4 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE messages_p5 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE messages_p6 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE messages_p7 PARTITION OF messages FOR VALUES WITH (MODULUS 8, REMAINDER 7);

-- Messages indexes (created on parent, inherited by partitions)
CREATE INDEX idx_messages_user_sphere ON messages(user_id, sphere_id);
CREATE INDEX idx_messages_user_scope ON messages(user_id, scope_id);
CREATE INDEX idx_messages_user_sphere_scope ON messages(user_id, sphere_id, scope_id);
CREATE INDEX idx_messages_user_status ON messages(user_id, argus_status) WHERE deleted_at IS NULL;
CREATE INDEX idx_messages_user_unread ON messages(user_id) WHERE is_read = false AND deleted_at IS NULL;
CREATE INDEX idx_messages_thread ON messages(user_id, thread_id);
CREATE INDEX idx_messages_gmail_date ON messages(user_id, gmail_internal_date DESC);
CREATE INDEX idx_messages_needs_classification ON messages(user_id) WHERE classification_source = 'pending';
CREATE INDEX idx_messages_connected_account ON messages(user_id, connected_account_id);


-- ============================================================================
-- TASKS TABLE (Partitioned by user_id, scope_id)
-- ============================================================================

CREATE TABLE tasks (
    task_id             TEXT NOT NULL,
    user_id             BIGINT NOT NULL,
    scope_id            TEXT NOT NULL DEFAULT '_unclassified',  -- Partition key, required
    PRIMARY KEY (user_id, scope_id, task_id),
    
    -- ═══════════════════════════════════════════════════════════════
    -- CORE CONTENT
    -- ═══════════════════════════════════════════════════════════════
    title               TEXT NOT NULL,
    description         TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION
    -- ═══════════════════════════════════════════════════════════════
    sphere_id           TEXT,
    -- Note: scope_id is above as part of primary key / partition key
    
    -- ═══════════════════════════════════════════════════════════════
    -- STATUS & PRIORITY
    -- ═══════════════════════════════════════════════════════════════
    status              TEXT NOT NULL DEFAULT 'pending',
    priority            TEXT DEFAULT 'normal',
    estimated_minutes   INTEGER,
    energy_level        TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- SCHEDULING
    -- ═══════════════════════════════════════════════════════════════
    due_date            DATE,
    due_time            TIME,
    scheduled_start     TIMESTAMP,
    scheduled_end       TIMESTAMP,
    recurrence_rule     TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- HIERARCHY
    -- ═══════════════════════════════════════════════════════════════
    parent_task_id      TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- ARGUS STATE
    -- ═══════════════════════════════════════════════════════════════
    argus_status        TEXT DEFAULT 'active',
    archived_at         TIMESTAMP,
    deleted_at          TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION METADATA
    -- ═══════════════════════════════════════════════════════════════
    classification_source   TEXT,
    classification_confidence DECIMAL(3,2),
    classified_at           TIMESTAMP,
    classified_by           TEXT,
    
    ai_suggested_sphere_id  TEXT,
    ai_suggested_scope_id   TEXT,
    ai_suggested_priority   TEXT,
    ai_suggested_due_date   DATE,
    
    -- ═══════════════════════════════════════════════════════════════
    -- AI-GENERATED CONTENT
    -- ═══════════════════════════════════════════════════════════════
    ai_reasoning            TEXT,
    ai_breakdown            JSONB,
    
    -- ═══════════════════════════════════════════════════════════════
    -- PROVENANCE
    -- ═══════════════════════════════════════════════════════════════
    created_by_decision_id  TEXT,
    source                  TEXT,
    source_id               TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- METADATA
    -- ═══════════════════════════════════════════════════════════════
    tags                JSONB,
    
    -- ═══════════════════════════════════════════════════════════════
    -- TIMESTAMPS
    -- ═══════════════════════════════════════════════════════════════
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW(),
    completed_at        TIMESTAMP,
    
    -- Constraints
    CONSTRAINT tasks_valid_status CHECK (status IN ('pending', 'in_progress', 'completed', 'cancelled', 'blocked')),
    CONSTRAINT tasks_valid_priority CHECK (priority IN ('urgent', 'high', 'normal', 'low')),
    CONSTRAINT tasks_valid_energy CHECK (energy_level IN ('high_focus', 'medium', 'low_energy', NULL)),
    CONSTRAINT tasks_valid_argus_status CHECK (argus_status IN ('active', 'archived', 'deleted'))
) PARTITION BY HASH (user_id, scope_id);

-- Create 8 partitions for tasks
CREATE TABLE tasks_p0 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE tasks_p1 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE tasks_p2 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE tasks_p3 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE tasks_p4 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE tasks_p5 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE tasks_p6 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE tasks_p7 PARTITION OF tasks FOR VALUES WITH (MODULUS 8, REMAINDER 7);

-- Tasks indexes
CREATE INDEX idx_tasks_user_sphere ON tasks(user_id, sphere_id);
CREATE INDEX idx_tasks_user_scope ON tasks(user_id, scope_id);
CREATE INDEX idx_tasks_user_sphere_scope ON tasks(user_id, sphere_id, scope_id);
CREATE INDEX idx_tasks_user_status ON tasks(user_id, status) WHERE deleted_at IS NULL;
CREATE INDEX idx_tasks_user_due ON tasks(user_id, due_date) WHERE status NOT IN ('completed', 'cancelled');
CREATE INDEX idx_tasks_user_priority ON tasks(user_id, priority) WHERE status = 'pending';


-- ============================================================================
-- EVENTS TABLE (Partitioned by user_id, scope_id)
-- ============================================================================

CREATE TABLE events (
    event_id            TEXT NOT NULL,
    user_id             BIGINT NOT NULL,
    scope_id            TEXT NOT NULL DEFAULT '_unclassified',  -- Partition key, required
    PRIMARY KEY (user_id, scope_id, event_id),
    
    -- Connected account (for calendar sync)
    connected_account_id INTEGER,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CORE CONTENT
    -- ═══════════════════════════════════════════════════════════════
    title               TEXT NOT NULL,
    description         TEXT,
    location            TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION
    -- ═══════════════════════════════════════════════════════════════
    sphere_id           TEXT,
    -- Note: scope_id is above as part of primary key / partition key
    
    -- ═══════════════════════════════════════════════════════════════
    -- TIMING
    -- ═══════════════════════════════════════════════════════════════
    start_time          TIMESTAMP NOT NULL,
    end_time            TIMESTAMP,
    is_all_day          BOOLEAN DEFAULT false,
    timezone            TEXT,
    recurrence_rule     TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- EVENT TYPE & STATUS
    -- ═══════════════════════════════════════════════════════════════
    event_type          TEXT DEFAULT 'event',
    status              TEXT DEFAULT 'confirmed',
    
    -- ═══════════════════════════════════════════════════════════════
    -- GOOGLE CALENDAR STATE
    -- ═══════════════════════════════════════════════════════════════
    gcal_id             TEXT,
    gcal_etag           TEXT,
    gcal_html_link      TEXT,
    gcal_status         TEXT,
    gcal_organizer      JSONB,
    gcal_attendees      JSONB,
    gcal_reminders      JSONB,
    gcal_last_synced    TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- ARGUS STATE
    -- ═══════════════════════════════════════════════════════════════
    argus_status        TEXT DEFAULT 'active',
    archived_at         TIMESTAMP,
    deleted_at          TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION METADATA
    -- ═══════════════════════════════════════════════════════════════
    classification_source   TEXT,
    classification_confidence DECIMAL(3,2),
    classified_at           TIMESTAMP,
    
    ai_suggested_sphere_id  TEXT,
    ai_suggested_scope_id   TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- PROVENANCE
    -- ═══════════════════════════════════════════════════════════════
    created_by_decision_id  TEXT,
    source                  TEXT,
    source_id               TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- TIMESTAMPS
    -- ═══════════════════════════════════════════════════════════════
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW(),
    
    -- Constraints
    CONSTRAINT events_valid_status CHECK (status IN ('confirmed', 'tentative', 'cancelled')),
    CONSTRAINT events_valid_argus_status CHECK (argus_status IN ('active', 'archived', 'deleted'))
) PARTITION BY HASH (user_id, scope_id);

-- Create 8 partitions for events
CREATE TABLE events_p0 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE events_p1 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE events_p2 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE events_p3 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE events_p4 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE events_p5 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE events_p6 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE events_p7 PARTITION OF events FOR VALUES WITH (MODULUS 8, REMAINDER 7);

-- Events indexes
CREATE INDEX idx_events_user_sphere ON events(user_id, sphere_id);
CREATE INDEX idx_events_user_scope ON events(user_id, scope_id);
CREATE INDEX idx_events_user_sphere_scope ON events(user_id, sphere_id, scope_id);
CREATE INDEX idx_events_user_time ON events(user_id, start_time) WHERE deleted_at IS NULL;
CREATE INDEX idx_events_user_upcoming ON events(user_id, start_time) WHERE start_time > NOW() AND deleted_at IS NULL;


-- ============================================================================
-- NOTES TABLE (Partitioned by user_id, scope_id)
-- ============================================================================

CREATE TABLE notes (
    note_id             TEXT NOT NULL,
    user_id             BIGINT NOT NULL,
    scope_id            TEXT NOT NULL DEFAULT '_unclassified',  -- Partition key, required
    PRIMARY KEY (user_id, scope_id, note_id),
    
    -- ═══════════════════════════════════════════════════════════════
    -- CORE CONTENT
    -- ═══════════════════════════════════════════════════════════════
    title               TEXT,
    content             TEXT,
    content_type        TEXT DEFAULT 'markdown',
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION
    -- ═══════════════════════════════════════════════════════════════
    sphere_id           TEXT,
    -- Note: scope_id is above as part of primary key / partition key
    
    -- ═══════════════════════════════════════════════════════════════
    -- NOTE TYPE
    -- ═══════════════════════════════════════════════════════════════
    note_type           TEXT DEFAULT 'note',
    
    -- ═══════════════════════════════════════════════════════════════
    -- ARGUS STATE
    -- ═══════════════════════════════════════════════════════════════
    argus_status        TEXT DEFAULT 'active',
    is_pinned           BOOLEAN DEFAULT false,
    archived_at         TIMESTAMP,
    deleted_at          TIMESTAMP,
    
    -- ═══════════════════════════════════════════════════════════════
    -- CLASSIFICATION METADATA
    -- ═══════════════════════════════════════════════════════════════
    classification_source   TEXT,
    classification_confidence DECIMAL(3,2),
    classified_at           TIMESTAMP,
    
    ai_suggested_sphere_id  TEXT,
    ai_suggested_scope_id   TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- AI-GENERATED CONTENT
    -- ═══════════════════════════════════════════════════════════════
    ai_summary              TEXT,
    ai_tags                 JSONB,
    
    -- ═══════════════════════════════════════════════════════════════
    -- METADATA
    -- ═══════════════════════════════════════════════════════════════
    tags                JSONB,
    
    -- ═══════════════════════════════════════════════════════════════
    -- PROVENANCE
    -- ═══════════════════════════════════════════════════════════════
    created_by_decision_id  TEXT,
    source                  TEXT,
    source_id               TEXT,
    
    -- ═══════════════════════════════════════════════════════════════
    -- TIMESTAMPS
    -- ═══════════════════════════════════════════════════════════════
    created_at          TIMESTAMP DEFAULT NOW(),
    updated_at          TIMESTAMP DEFAULT NOW(),
    
    -- Constraints
    CONSTRAINT notes_valid_type CHECK (note_type IN ('note', 'journal', 'meeting_notes', 'template', 'reference')),
    CONSTRAINT notes_valid_argus_status CHECK (argus_status IN ('active', 'archived', 'deleted'))
) PARTITION BY HASH (user_id, scope_id);

-- Create 8 partitions for notes
CREATE TABLE notes_p0 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE notes_p1 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 1);
CREATE TABLE notes_p2 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 2);
CREATE TABLE notes_p3 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 3);
CREATE TABLE notes_p4 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 4);
CREATE TABLE notes_p5 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 5);
CREATE TABLE notes_p6 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 6);
CREATE TABLE notes_p7 PARTITION OF notes FOR VALUES WITH (MODULUS 8, REMAINDER 7);

-- Notes indexes
CREATE INDEX idx_notes_user_sphere ON notes(user_id, sphere_id);
CREATE INDEX idx_notes_user_scope ON notes(user_id, scope_id);
CREATE INDEX idx_notes_user_sphere_scope ON notes(user_id, sphere_id, scope_id);
CREATE INDEX idx_notes_user_type ON notes(user_id, note_type) WHERE deleted_at IS NULL;


-- ============================================================================
-- ENTITY RELATIONSHIPS TABLE (Universal linking)
-- ============================================================================

CREATE TABLE entity_relationships (
    relationship_id     BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    -- Source entity
    source_entity_type  TEXT NOT NULL,
    source_entity_id    TEXT NOT NULL,
    
    -- Target entity
    target_entity_type  TEXT NOT NULL,
    target_entity_id    TEXT NOT NULL,
    
    -- Relationship metadata
    relationship_type   TEXT NOT NULL,
    strength            DECIMAL(3,2),
    notes               TEXT,
    
    -- Provenance
    created_by_decision_id  TEXT,
    created_by_user         BOOLEAN DEFAULT false,
    created_by_system       BOOLEAN DEFAULT false,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT NOW(),
    
    -- Constraints
    CONSTRAINT er_valid_source_type CHECK (source_entity_type IN ('message', 'task', 'event', 'note', 'decision')),
    CONSTRAINT er_valid_target_type CHECK (target_entity_type IN ('message', 'task', 'event', 'note', 'decision')),
    CONSTRAINT er_valid_relationship CHECK (relationship_type IN (
        'derived_from',     -- B was created because of A
        'related_to',       -- A and B are related
        'blocks',           -- A blocks B
        'blocked_by',       -- A is blocked by B
        'parent_of',        -- A is parent of B
        'child_of',         -- A is child of B
        'mentions',         -- A mentions B
        'schedules',        -- A schedules B (message schedules event)
        'responds_to',      -- A is response to B
        'duplicates',       -- A duplicates B
        'supersedes'        -- A supersedes/replaces B
    )),
    
    -- Prevent duplicate relationships
    UNIQUE (user_id, source_entity_type, source_entity_id, target_entity_type, target_entity_id, relationship_type)
);

-- Entity relationships indexes
CREATE INDEX idx_er_user ON entity_relationships(user_id);
CREATE INDEX idx_er_source ON entity_relationships(user_id, source_entity_type, source_entity_id);
CREATE INDEX idx_er_target ON entity_relationships(user_id, target_entity_type, target_entity_id);
CREATE INDEX idx_er_decision ON entity_relationships(created_by_decision_id) WHERE created_by_decision_id IS NOT NULL;


-- ============================================================================
-- ENTITY HISTORY TABLE (Audit trail)
-- ============================================================================

CREATE TABLE entity_history (
    history_id          BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL,
    
    -- Which entity changed
    entity_type         TEXT NOT NULL,
    entity_id           TEXT NOT NULL,
    
    -- What changed
    change_type         TEXT NOT NULL,
    field_name          TEXT,
    old_value           JSONB,
    new_value           JSONB,
    
    -- Who/what made the change
    change_source       TEXT NOT NULL,
    decision_id         TEXT,
    changed_by_user_id  BIGINT,
    
    -- Additional context
    change_reason       TEXT,
    
    -- Timestamp
    created_at          TIMESTAMP DEFAULT NOW(),
    
    -- Constraints
    CONSTRAINT eh_valid_entity_type CHECK (entity_type IN ('message', 'task', 'event', 'note', 'decision')),
    CONSTRAINT eh_valid_change_type CHECK (change_type IN ('created', 'updated', 'deleted', 'restored', 'classified', 'reclassified')),
    CONSTRAINT eh_valid_change_source CHECK (change_source IN ('user', 'ai', 'rule', 'gmail_sync', 'gcal_sync', 'system', 'decision'))
);

-- Entity history indexes
CREATE INDEX idx_eh_user_entity ON entity_history(user_id, entity_type, entity_id);
CREATE INDEX idx_eh_user_time ON entity_history(user_id, created_at DESC);
CREATE INDEX idx_eh_decision ON entity_history(decision_id) WHERE decision_id IS NOT NULL;


-- ============================================================================
-- UPDATE DECISIONS TABLE (Add actual_entity_id tracking)
-- ============================================================================

ALTER TABLE decisions 
    ADD COLUMN IF NOT EXISTS actual_entity_id TEXT,
    ADD COLUMN IF NOT EXISTS input_context_snapshot_id TEXT;


-- ============================================================================
-- CONTEXT SNAPSHOTS TABLE (For decision replay)
-- ============================================================================

CREATE TABLE IF NOT EXISTS context_snapshots (
    snapshot_id         TEXT PRIMARY KEY,
    run_id              TEXT REFERENCES runs(run_id),
    user_id             BIGINT NOT NULL,
    
    -- The full context as sent to AI
    raw_context         JSONB NOT NULL,
    
    -- Extracted entity references for quick lookup
    entity_refs         JSONB,
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_snapshots_run ON context_snapshots(run_id);
CREATE INDEX idx_snapshots_user ON context_snapshots(user_id);


-- ============================================================================
-- HELPER VIEW: All entities unified
-- ============================================================================

CREATE OR REPLACE VIEW v_all_entities AS
SELECT 
    user_id,
    'message' as entity_type,
    message_id as entity_id,
    COALESCE(subject, snippet, '(no subject)') as title,
    sphere_id,
    scope_id,
    argus_status,
    deleted_at,
    gmail_internal_date as entity_date,
    created_by_decision_id
FROM messages
UNION ALL
SELECT 
    user_id,
    'task' as entity_type,
    task_id as entity_id,
    title,
    sphere_id,
    scope_id,
    argus_status,
    deleted_at,
    COALESCE(due_date::timestamp, created_at) as entity_date,
    created_by_decision_id
FROM tasks
UNION ALL
SELECT 
    user_id,
    'event' as entity_type,
    event_id as entity_id,
    title,
    sphere_id,
    scope_id,
    argus_status,
    deleted_at,
    start_time as entity_date,
    created_by_decision_id
FROM events
UNION ALL
SELECT 
    user_id,
    'note' as entity_type,
    note_id as entity_id,
    COALESCE(title, LEFT(content, 50)) as title,
    sphere_id,
    scope_id,
    argus_status,
    deleted_at,
    created_at as entity_date,
    created_by_decision_id
FROM notes;


-- ============================================================================
-- TRIGGERS: Auto-update updated_at
-- ============================================================================

CREATE TRIGGER update_messages_updated_at BEFORE UPDATE ON messages
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_tasks_updated_at BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_events_updated_at BEFORE UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

CREATE TRIGGER update_notes_updated_at BEFORE UPDATE ON notes
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();


-- ============================================================================
-- DONE
-- ============================================================================

SELECT 'Migration 005 complete! Created partitioned tables:' as status;
SELECT 'messages (8 partitions), tasks (8 partitions), events (8 partitions), notes (8 partitions)' as tables;
SELECT 'entity_relationships, entity_history, context_snapshots' as support_tables;
