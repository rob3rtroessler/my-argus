-- Add AI-related columns to events table
-- These are used when Argus creates events from decisions

ALTER TABLE events ADD COLUMN IF NOT EXISTS ai_generated BOOLEAN DEFAULT FALSE;
ALTER TABLE events ADD COLUMN IF NOT EXISTS ai_reasoning TEXT;
ALTER TABLE events ADD COLUMN IF NOT EXISTS optimization_status VARCHAR(50) DEFAULT 'manual_init';
ALTER TABLE events ADD COLUMN IF NOT EXISTS source VARCHAR(50);
ALTER TABLE events ADD COLUMN IF NOT EXISTS source_id VARCHAR(255);
