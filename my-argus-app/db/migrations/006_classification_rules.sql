-- Migration 006: Classification Rules for Auto-Categorizing Emails
-- 
-- This migration creates:
-- 1. classification_rules table - stores rules for auto-classifying incoming emails
-- 2. Rules can match on: sender email, sender domain, subject patterns, etc.
-- 3. Each rule assigns a scope_id and optionally a sphere_id
--
-- Run with: docker exec -i argus-postgres psql -U argus -d argus < db/migrations/006_classification_rules.sql

-- ============================================================================
-- CLASSIFICATION RULES TABLE
-- ============================================================================

CREATE TABLE IF NOT EXISTS classification_rules (
    rule_id         TEXT PRIMARY KEY,
    user_id         BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Rule metadata
    name            TEXT NOT NULL,
    description     TEXT,
    priority        INTEGER DEFAULT 100,  -- Lower = higher priority (0-1000)
    is_active       BOOLEAN DEFAULT true,
    
    -- Match conditions (all non-null conditions must match = AND logic)
    match_from_email        TEXT,          -- Exact email match
    match_from_domain       TEXT,          -- Domain match (e.g., "codametrix.com")
    match_to_email          TEXT,          -- Recipient email match
    match_subject_contains  TEXT,          -- Subject contains (case insensitive)
    match_subject_regex     TEXT,          -- Subject regex pattern
    match_body_contains     TEXT,          -- Body contains (case insensitive)
    match_has_attachment    BOOLEAN,       -- Has attachment
    match_gmail_label       TEXT,          -- Has specific Gmail label
    
    -- Classification to apply
    assign_scope_id         TEXT NOT NULL,  -- Scope to assign
    assign_sphere_id        TEXT,           -- Sphere to assign (optional, can be derived from scope)
    
    -- Audit fields
    times_applied   INTEGER DEFAULT 0,
    last_applied_at TIMESTAMPTZ,
    created_at      TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at      TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);

-- Indexes for efficient rule lookup
CREATE INDEX IF NOT EXISTS idx_rules_user_active ON classification_rules(user_id, is_active);
CREATE INDEX IF NOT EXISTS idx_rules_priority ON classification_rules(user_id, priority) WHERE is_active = true;
CREATE INDEX IF NOT EXISTS idx_rules_from_email ON classification_rules(match_from_email) WHERE match_from_email IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_rules_from_domain ON classification_rules(match_from_domain) WHERE match_from_domain IS NOT NULL;

-- ============================================================================
-- RULE APPLICATION LOG (optional - tracks which rules were applied to which messages)
-- ============================================================================

CREATE TABLE IF NOT EXISTS rule_applications (
    id              BIGSERIAL PRIMARY KEY,
    rule_id         TEXT NOT NULL REFERENCES classification_rules(rule_id) ON DELETE CASCADE,
    message_id      TEXT NOT NULL,
    user_id         BIGINT NOT NULL REFERENCES users(user_id),
    applied_at      TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    
    -- What was assigned
    assigned_scope_id   TEXT NOT NULL,
    assigned_sphere_id  TEXT
);

CREATE INDEX IF NOT EXISTS idx_rule_apps_message ON rule_applications(message_id);
CREATE INDEX IF NOT EXISTS idx_rule_apps_rule ON rule_applications(rule_id);

-- ============================================================================
-- HELPER FUNCTION: Apply rules to a message
-- ============================================================================

-- Function to find matching rules for a message and return the highest priority match
CREATE OR REPLACE FUNCTION find_matching_rule(
    p_user_id BIGINT,
    p_from_email TEXT,
    p_subject TEXT,
    p_body_text TEXT,
    p_gmail_labels TEXT[],
    p_has_attachment BOOLEAN
) RETURNS TABLE (
    rule_id TEXT,
    assign_scope_id TEXT,
    assign_sphere_id TEXT
) AS $$
BEGIN
    RETURN QUERY
    SELECT 
        r.rule_id,
        r.assign_scope_id,
        r.assign_sphere_id
    FROM classification_rules r
    WHERE r.user_id = p_user_id
      AND r.is_active = true
      -- Match conditions (all specified conditions must match)
      AND (r.match_from_email IS NULL OR LOWER(p_from_email) = LOWER(r.match_from_email))
      AND (r.match_from_domain IS NULL OR LOWER(p_from_email) LIKE '%@' || LOWER(r.match_from_domain))
      AND (r.match_subject_contains IS NULL OR LOWER(p_subject) LIKE '%' || LOWER(r.match_subject_contains) || '%')
      AND (r.match_subject_regex IS NULL OR p_subject ~ r.match_subject_regex)
      AND (r.match_body_contains IS NULL OR LOWER(COALESCE(p_body_text, '')) LIKE '%' || LOWER(r.match_body_contains) || '%')
      AND (r.match_has_attachment IS NULL OR r.match_has_attachment = p_has_attachment)
      AND (r.match_gmail_label IS NULL OR r.match_gmail_label = ANY(p_gmail_labels))
    ORDER BY r.priority ASC, r.created_at ASC
    LIMIT 1;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION find_matching_rule IS 'Finds the highest priority matching rule for a message';

-- ============================================================================
-- GRANT PERMISSIONS
-- ============================================================================

GRANT ALL ON classification_rules TO argus;
GRANT ALL ON rule_applications TO argus;
GRANT ALL ON rule_applications_id_seq TO argus;

SELECT 'Migration 006 complete: classification_rules table created' AS status;
