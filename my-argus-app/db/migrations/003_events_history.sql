-- Migration 003: Add history tracking to events (like tasks)
-- 
-- Run with: psql -U argus -d argus -f 003_events_history.sql

-- Add optimization_status and reasoning_history to events
ALTER TABLE events ADD COLUMN IF NOT EXISTS optimization_status TEXT 
    CHECK (optimization_status IN ('manual_init', 'ai_optimized', 'manual_override', 'ai_acknowledged'))
    DEFAULT 'manual_init';

ALTER TABLE events ADD COLUMN IF NOT EXISTS reasoning_history JSONB DEFAULT '[]'::jsonb;

ALTER TABLE events ADD COLUMN IF NOT EXISTS last_ai_optimization_at TIMESTAMP;

-- Done!
SELECT 'Migration 003 complete - Events history fields added!' as status;
