-- Migration 004: Google OAuth Authentication
-- 
-- Adds Google OAuth support to users table and creates connected_accounts table
-- for linking multiple Gmail/Calendar accounts per user.
--
-- Run with: docker exec -i argus-postgres psql -U argus -d argus -f - < db/migrations/004_google_auth.sql

-- ============================================================================
-- UPDATE USERS TABLE
-- ============================================================================

-- Add Google OAuth fields to users table
ALTER TABLE users ADD COLUMN IF NOT EXISTS google_id VARCHAR(255) UNIQUE;
ALTER TABLE users ADD COLUMN IF NOT EXISTS picture TEXT;
ALTER TABLE users ADD COLUMN IF NOT EXISTS auth_provider VARCHAR(50) DEFAULT 'local';
ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMP;

-- Make email unique (required for OAuth)
-- First, handle any duplicates if they exist
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint WHERE conname = 'users_email_key'
    ) THEN
        ALTER TABLE users ADD CONSTRAINT users_email_key UNIQUE (email);
    END IF;
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

-- Index for Google ID lookups
CREATE INDEX IF NOT EXISTS idx_users_google_id ON users(google_id);
CREATE INDEX IF NOT EXISTS idx_users_email ON users(email);

-- ============================================================================
-- CREATE CONNECTED_ACCOUNTS TABLE
-- ============================================================================

CREATE TABLE IF NOT EXISTS connected_accounts (
    account_id SERIAL PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(user_id) ON DELETE CASCADE,
    
    -- Provider info
    provider VARCHAR(50) NOT NULL DEFAULT 'google',
    provider_account_id VARCHAR(255) NOT NULL,
    
    -- Account details
    email VARCHAR(255) NOT NULL,
    name VARCHAR(255),
    picture TEXT,
    
    -- OAuth tokens (should be encrypted in production)
    access_token TEXT,
    refresh_token TEXT NOT NULL,
    token_expires_at TIMESTAMP,
    
    -- Permissions granted
    scopes JSONB DEFAULT '[]'::jsonb,
    
    -- Sync settings
    sync_enabled BOOLEAN DEFAULT true,
    sync_gmail BOOLEAN DEFAULT true,
    sync_calendar BOOLEAN DEFAULT true,
    last_gmail_sync_at TIMESTAMP,
    last_calendar_sync_at TIMESTAMP,
    gmail_history_id VARCHAR(255),
    calendar_sync_token TEXT,
    
    -- Metadata
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Constraints
    UNIQUE(user_id, provider, provider_account_id)
);

CREATE INDEX IF NOT EXISTS idx_connected_accounts_user ON connected_accounts(user_id);
CREATE INDEX IF NOT EXISTS idx_connected_accounts_email ON connected_accounts(email);

-- ============================================================================
-- UPDATE MESSAGES TABLE
-- ============================================================================

-- Add connected_account reference to messages for tracking email source
ALTER TABLE messages ADD COLUMN IF NOT EXISTS connected_account_id INTEGER 
    REFERENCES connected_accounts(account_id) ON DELETE SET NULL;
ALTER TABLE messages ADD COLUMN IF NOT EXISTS thread_id VARCHAR(255);

-- Index for finding messages by external ID (Gmail message ID)
CREATE INDEX IF NOT EXISTS idx_messages_external_id ON messages(external_id) WHERE external_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_messages_connected_account ON messages(connected_account_id);

-- ============================================================================
-- UPDATE EVENTS TABLE
-- ============================================================================

-- Add connected_account reference to events for tracking calendar source
ALTER TABLE events ADD COLUMN IF NOT EXISTS connected_account_id INTEGER
    REFERENCES connected_accounts(account_id) ON DELETE SET NULL;

CREATE INDEX IF NOT EXISTS idx_events_connected_account ON events(connected_account_id);

-- ============================================================================
-- DONE
-- ============================================================================

SELECT 'Migration 004 complete - Google OAuth tables ready!' as status;
