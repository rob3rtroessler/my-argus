-- Migration: Change due_date from DATE to TIMESTAMP to support deadline times
-- This allows deadlines to include specific hours/minutes

-- Drop the unused v_all_entities view (replaced by bronze_entity_changelog)
DROP VIEW IF EXISTS v_all_entities;

-- Alter the columns to support datetime with time
ALTER TABLE tasks 
    ALTER COLUMN due_date TYPE TIMESTAMP USING due_date::timestamp;

ALTER TABLE tasks 
    ALTER COLUMN ai_suggested_due_date TYPE TIMESTAMP USING ai_suggested_due_date::timestamp;

-- Add a comment explaining the change
COMMENT ON COLUMN tasks.due_date IS 'Task deadline with optional time (Boston local time)';
