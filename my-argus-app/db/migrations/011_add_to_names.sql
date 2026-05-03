-- Migration 011: Add to_names column to store recipient names
-- Currently we only store to_emails (email addresses), but Gmail provides full "Name <email>" format
-- This preserves the recipient names for better display

ALTER TABLE messages ADD COLUMN IF NOT EXISTS to_names TEXT[];
ALTER TABLE messages ADD COLUMN IF NOT EXISTS cc_names TEXT[];

COMMENT ON COLUMN messages.to_names IS 'Recipient display names corresponding to to_emails array';
COMMENT ON COLUMN messages.cc_names IS 'CC recipient display names corresponding to cc_emails array';
