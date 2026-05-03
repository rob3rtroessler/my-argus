-- Migration 007: Unified Bronze Entity Changelog
-- 
-- Creates a unified changelog following medallion architecture:
-- - Bronze: Raw change events (this table)
-- - Silver: Could be aggregated/enriched views (future)
-- - Gold: Analytics-ready summaries (future)
--
-- Key improvements over old entity_history:
-- 1. One row per change event (not per field)
-- 2. Changes stored as JSONB array
-- 3. Same structure for manual, rule, and AI changes
-- 4. Enables learning from human feedback
-- 5. Snapshot for replay/reconstruction
--
-- Run with: psql -U argus -d argus -f 007_bronze_entity_changelog.sql

-- ============================================================================
-- CREATE NEW TABLE
-- ============================================================================

CREATE TABLE bronze_entity_changelog (
    -- Primary key
    changelog_id        BIGSERIAL PRIMARY KEY,
    
    -- Entity identification
    user_id             BIGINT NOT NULL,
    entity_type         TEXT NOT NULL,
    entity_id           TEXT NOT NULL,
    
    -- Timestamp
    created_at          TIMESTAMP DEFAULT NOW(),
    
    -- Change source (unified: manual, rule, or argus-ai)
    change_source       TEXT NOT NULL,
    
    -- AI provenance (null for manual/rule changes)
    decision_id         TEXT,               -- Links to decisions table
    run_id              TEXT,               -- Links to runs table (full context)
    
    -- The changes (JSONB array - all field changes in one entry)
    -- Format: [{"field": "priority", "from": "medium", "to": "urgent"}, ...]
    changes             JSONB NOT NULL,
    
    -- Reasoning/explanation
    -- AI always provides, humans can optionally explain their changes
    reasoning           TEXT,
    
    -- Full entity snapshot after change (for reconstruction/replay)
    snapshot_after      JSONB,
    
    -- Constraints
    CONSTRAINT bec_valid_entity_type CHECK (entity_type IN ('message', 'task', 'event', 'note')),
    CONSTRAINT bec_valid_change_source CHECK (change_source IN ('manual', 'rule', 'argus-ai'))
);

-- ============================================================================
-- INDEXES FOR FAST QUERIES
-- ============================================================================

-- Primary query pattern: get changelog for a specific entity
CREATE INDEX idx_bec_user_entity ON bronze_entity_changelog(user_id, entity_type, entity_id);

-- Timeline queries: recent changes for a user
CREATE INDEX idx_bec_user_time ON bronze_entity_changelog(user_id, created_at DESC);

-- AI decision lookup
CREATE INDEX idx_bec_decision ON bronze_entity_changelog(decision_id) WHERE decision_id IS NOT NULL;

-- Run lookup (for tracing all changes from an AI run)
CREATE INDEX idx_bec_run ON bronze_entity_changelog(run_id) WHERE run_id IS NOT NULL;

-- Entity type filtering (e.g., all task changes)
CREATE INDEX idx_bec_user_type_time ON bronze_entity_changelog(user_id, entity_type, created_at DESC);


-- ============================================================================
-- MIGRATE EXISTING DATA FROM entity_history
-- ============================================================================

-- The old entity_history had one row per field change
-- We need to group by (user_id, entity_type, entity_id, created_at, change_source) 
-- and aggregate the field changes into a JSON array

-- First, let's handle the data migration
-- Group changes that happened at the same time (within 1 second) into single entries

INSERT INTO bronze_entity_changelog (
    user_id,
    entity_type,
    entity_id,
    created_at,
    change_source,
    decision_id,
    run_id,
    changes,
    reasoning,
    snapshot_after
)
SELECT 
    user_id,
    entity_type,
    entity_id,
    MIN(created_at) as created_at,
    -- Map old change_source values to new ones
    CASE 
        WHEN change_source = 'user' THEN 'manual'
        WHEN change_source = 'rule' THEN 'rule'
        WHEN change_source IN ('ai', 'decision') THEN 'argus-ai'
        ELSE 'manual'  -- Default fallback
    END as change_source,
    MAX(decision_id) as decision_id,  -- Should be same for grouped entries
    NULL as run_id,  -- Old table didn't have this
    -- Aggregate field changes into JSON array
    jsonb_agg(
        jsonb_build_object(
            'field', COALESCE(field_name, 'unknown'),
            'from', old_value,
            'to', new_value
        )
    ) as changes,
    MAX(change_reason) as reasoning,  -- Use change_reason as reasoning
    NULL as snapshot_after  -- Old table didn't have snapshots
FROM entity_history
GROUP BY 
    user_id, 
    entity_type, 
    entity_id, 
    -- Group by second (changes within same second are one event)
    date_trunc('second', created_at),
    change_source,
    -- Keep decision_id in grouping to not mix different decisions
    decision_id;


-- ============================================================================
-- KEEP OLD TABLE FOR SAFETY (rename it)
-- ============================================================================

-- Rename old table instead of dropping (can drop later after verification)
ALTER TABLE entity_history RENAME TO _deprecated_entity_history;

-- Add comment explaining deprecation
COMMENT ON TABLE _deprecated_entity_history IS 'Deprecated: Migrated to bronze_entity_changelog on 2026-02-23. Safe to drop after verification.';


-- ============================================================================
-- CREATE HELPER VIEW FOR COMMON QUERIES
-- ============================================================================

-- View to get human-readable changelog entries
CREATE OR REPLACE VIEW v_entity_changelog AS
SELECT 
    c.changelog_id,
    c.user_id,
    c.entity_type,
    c.entity_id,
    c.created_at,
    c.change_source,
    c.decision_id,
    c.run_id,
    c.changes,
    c.reasoning,
    -- Count of fields changed
    jsonb_array_length(c.changes) as field_count,
    -- Link to decision reasoning if AI
    d.reasoning_summary as ai_reasoning_summary,
    d.certainty as ai_certainty
FROM bronze_entity_changelog c
LEFT JOIN decisions d ON c.decision_id = d.decision_id;


-- ============================================================================
-- VERIFICATION
-- ============================================================================

DO $$
DECLARE
    old_count INTEGER;
    new_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO old_count FROM _deprecated_entity_history;
    SELECT COUNT(*) INTO new_count FROM bronze_entity_changelog;
    
    RAISE NOTICE 'Migration complete!';
    RAISE NOTICE 'Old entity_history rows: %', old_count;
    RAISE NOTICE 'New bronze_entity_changelog rows: % (grouped by change event)', new_count;
END $$;


-- ============================================================================
-- DONE
-- ============================================================================

SELECT 'Migration 007 complete!' as status;
SELECT 'Created bronze_entity_changelog with unified structure' as details;
SELECT 'Old entity_history renamed to _deprecated_entity_history' as note;
