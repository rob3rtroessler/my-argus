-- Migration: Add missing AI columns to tasks table
-- These columns are expected by the Pydantic model but missing from the schema

-- Add ai_generated column
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS ai_generated BOOLEAN DEFAULT FALSE;

-- Add optimization_status column  
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS optimization_status TEXT DEFAULT 'manual_init';

-- Add reasoning_history column (JSONB array for tracking changes)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS reasoning_history JSONB;

-- Add last_ai_optimization_at column
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS last_ai_optimization_at TIMESTAMP;

-- Add blocked_by_task_ids (JSONB array)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS blocked_by_task_ids JSONB;

-- Add related_message_ids (JSONB array)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS related_message_ids JSONB;

-- Add related_note_ids (JSONB array)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS related_note_ids JSONB;

-- Add related_event_ids (JSONB array)
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS related_event_ids JSONB;

-- Add constraint for optimization_status
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'tasks_valid_optimization_status'
    ) THEN
        ALTER TABLE tasks ADD CONSTRAINT tasks_valid_optimization_status 
        CHECK (optimization_status IN ('manual_init', 'ai_optimized', 'manual_override', 'ai_acknowledged', NULL));
    END IF;
END $$;

-- Output
SELECT 'Migration 008: Added missing task AI columns' as status;
