-- Migration 002: Events (Calendar) Table
-- Calendar events with recurrence support
-- 
-- Run with: psql -U argus -d argus -f 002_events_table.sql

-- ============================================================================
-- EVENTS TABLE
-- ============================================================================

CREATE TABLE IF NOT EXISTS events (
    event_id            BIGSERIAL PRIMARY KEY,
    user_id             BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Content
    title               TEXT NOT NULL,
    description         TEXT,
    location            TEXT,
    
    -- Timing
    start_time          TIMESTAMP NOT NULL,
    end_time            TIMESTAMP,
    all_day             BOOLEAN DEFAULT false,
    timezone            TEXT DEFAULT 'America/New_York',
    
    -- Recurrence (RFC 5545 RRULE format)
    -- Examples:
    --   FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR (weekdays)
    --   FREQ=MONTHLY;BYMONTHDAY=15 (15th of each month)
    --   FREQ=YEARLY;BYMONTH=8;BYMONTHDAY=16 (August 16 yearly)
    recurrence_rule     TEXT,
    recurrence_end      DATE,              -- When recurrence stops
    parent_event_id     BIGINT REFERENCES events(event_id),  -- For recurring instances
    
    -- Classification
    sphere_id           TEXT REFERENCES spheres(sphere_id),
    scope_id            TEXT REFERENCES scopes(scope_id),
    event_type          TEXT DEFAULT 'event' CHECK (event_type IN ('event', 'meeting', 'reminder', 'deadline', 'work_block', 'personal_block')),
    
    -- External sync
    external_id         TEXT,              -- Google Calendar event ID
    external_source     TEXT,              -- google, outlook, etc.
    external_link       TEXT,              -- Meeting link (Zoom, Meet, etc.)
    
    -- Attendees (JSON array)
    attendees           JSONB,             -- [{email, name, status}]
    
    -- Status
    status              TEXT DEFAULT 'confirmed' CHECK (status IN ('confirmed', 'tentative', 'cancelled')),
    
    -- AI
    ai_generated        BOOLEAN DEFAULT false,
    ai_reasoning        TEXT,
    
    -- Related items
    related_task_ids    JSONB,             -- array of task_ids
    
    -- Metadata
    color               TEXT,              -- Override color
    reminder_minutes    INTEGER[],         -- Array of reminder times [30, 10, 0]
    
    -- Timestamps
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for common queries
CREATE INDEX IF NOT EXISTS idx_events_user_id ON events(user_id);
CREATE INDEX IF NOT EXISTS idx_events_start_time ON events(start_time);
CREATE INDEX IF NOT EXISTS idx_events_scope_id ON events(scope_id);
CREATE INDEX IF NOT EXISTS idx_events_recurrence ON events(parent_event_id) WHERE parent_event_id IS NOT NULL;

-- Auto-update updated_at
CREATE TRIGGER update_events_updated_at BEFORE UPDATE ON events
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- ============================================================================
-- VIEW: User's events with sphere/scope info
-- ============================================================================

CREATE OR REPLACE VIEW v_user_events AS
SELECT 
    e.*,
    s.name as sphere_name,
    s.color as sphere_color,
    sc.name as scope_name,
    sc.full_name as scope_full_name,
    sc.color as scope_color
FROM events e
LEFT JOIN spheres s ON e.sphere_id = s.sphere_id
LEFT JOIN scopes sc ON e.scope_id = sc.scope_id;

-- Done!
SELECT 'Migration 002 complete - Events table created!' as status;
