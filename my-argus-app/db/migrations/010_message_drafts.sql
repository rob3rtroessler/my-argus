-- Migration 010: Add draft_response support and new Argus action types
-- Allows Argus AI to save draft email responses and use new action types

-- ============================================================================
-- 1. Update decisions table to allow new action types
-- ============================================================================

-- Drop the old constraint
ALTER TABLE decisions DROP CONSTRAINT IF EXISTS decisions_action_check;

-- Add new constraint with expanded action types
ALTER TABLE decisions ADD CONSTRAINT decisions_action_check 
CHECK (action IN (
    'optimize',        -- Update existing entity
    'create',          -- Create new task
    'archive',         -- Archive a task
    'create_event',    -- Create new calendar event
    'draft_response',  -- Draft an email reply
    'extract_tasks',   -- Extract tasks from a message
    'flag_message'     -- Flag message for attention
));

-- ============================================================================
-- 2. Add draft_response columns to messages table
-- ============================================================================

ALTER TABLE messages 
ADD COLUMN IF NOT EXISTS draft_response JSONB DEFAULT NULL,
ADD COLUMN IF NOT EXISTS draft_response_created_at TIMESTAMP DEFAULT NULL,
ADD COLUMN IF NOT EXISTS draft_response_source TEXT DEFAULT NULL;

-- Add comment explaining the structure
COMMENT ON COLUMN messages.draft_response IS 'JSON object containing AI-generated draft response: {subject, body, tone, suggested_send_time}';
COMMENT ON COLUMN messages.draft_response_source IS 'Source of draft: argus_decision, manual';

-- Index for finding messages with drafts
CREATE INDEX IF NOT EXISTS idx_messages_has_draft 
ON messages ((draft_response IS NOT NULL)) 
WHERE draft_response IS NOT NULL;
