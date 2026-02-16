-- =============================================================================
-- Coding Quality Case Comments Table
-- =============================================================================
-- Schema: argus (Silver layer)
-- Purpose: Store user comments on coding quality cases and specific code items
-- Author: Argus Team
-- Created: 2025-11-12
-- =============================================================================

CREATE TABLE IF NOT EXISTS dev.argus.silver_coding_quality_case_comments (
  -- Primary key (auto-increment)
  comment_id          BIGINT GENERATED ALWAYS AS IDENTITY,
  
  -- Case reference
  case_id             STRING NOT NULL COMMENT 'Unique identifier for the coding quality case',
  
  -- User information
  user_email          STRING NOT NULL COMMENT 'Email of the user who created the comment',
  
  -- Comment location and scope
  comment_location    STRING NOT NULL COMMENT 'Location of comment: GENERAL, ICD, CPT, MODIFIER',
  code_value          STRING COMMENT 'Specific code value (e.g., R41.82) - NULL for GENERAL comments',
  
  -- Comment content
  comment_text        STRING NOT NULL COMMENT 'The actual comment text',
  
  -- Audit timestamps
  created_at          TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP() COMMENT 'When the comment was created',
  updated_at          TIMESTAMP COMMENT 'When the comment was last updated (NULL if never updated)',
  
  -- Soft delete support
  is_deleted          BOOLEAN NOT NULL DEFAULT FALSE COMMENT 'Soft delete flag',
  deleted_at          TIMESTAMP COMMENT 'When the comment was soft deleted (NULL if not deleted)',
  
  -- Constraints (Note: CHECK constraints not supported in Databricks - enforced in application layer)
  CONSTRAINT pk_comments PRIMARY KEY (comment_id)
)
COMMENT 'Stores user comments on coding quality cases and specific code items (ICD/CPT/Modifier)'
TBLPROPERTIES (
  'delta.feature.allowColumnDefaults' = 'supported',
  'delta.enableChangeDataFeed' = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true',
  'delta.autoOptimize.autoCompact' = 'true'
);

-- =============================================================================
-- Application-Layer Validation
-- =============================================================================
-- Note: Databricks doesn't support CHECK constraints, so we enforce these rules
-- in the backend API (FastAPI routes/services):
--
-- 1. comment_location must be one of: 'GENERAL', 'ICD', 'CPT', 'MODIFIER'
-- 2. If comment_location = 'GENERAL', then code_value must be NULL
-- 3. If comment_location = 'ICD'/'CPT'/'MODIFIER', then code_value must be NOT NULL
-- 4. comment_text must not be empty (min length check)
-- 5. user_email must be a valid email format
--
-- See: backend/services/coding_quality_comments_service.py for validation logic
-- =============================================================================

-- =============================================================================
-- Indexes for Performance
-- =============================================================================

-- Index on case_id for fast lookup of all comments for a case
CREATE INDEX IF NOT EXISTS idx_case_id 
  ON dev.argus.silver_coding_quality_case_comments (case_id);

-- Index on case_id + location for filtered queries
CREATE INDEX IF NOT EXISTS idx_case_location 
  ON dev.argus.silver_coding_quality_case_comments (case_id, comment_location);

-- Index on case_id + location + code_value for code-specific queries
CREATE INDEX IF NOT EXISTS idx_case_location_code 
  ON dev.argus.silver_coding_quality_case_comments (case_id, comment_location, code_value);

-- Index on user_email for user-specific queries (future feature)
CREATE INDEX IF NOT EXISTS idx_user_email 
  ON dev.argus.silver_coding_quality_case_comments (user_email);

-- Index on created_at for time-based queries
CREATE INDEX IF NOT EXISTS idx_created_at 
  ON dev.argus.silver_coding_quality_case_comments (created_at);


-- =============================================================================
-- Sample Data (for testing)
-- =============================================================================

-- Uncomment to insert sample data for testing:

/*
INSERT INTO dev.argus.silver_coding_quality_case_comments 
  (case_id, user_email, comment_location, code_value, comment_text)
VALUES
  -- General comment
  ('ucsfhs.ucsf|radiology|app|acc.10025921933|c180290788|p180303533|prod', 
   'ryan.roessler@codametrix.com', 
   'GENERAL', 
   NULL, 
   'Overall documentation looks incomplete, needs provider follow-up.'),
  
  -- ICD-specific comment
  ('ucsfhs.ucsf|radiology|app|acc.10025921933|c180290788|p180303533|prod', 
   'jane.doe@codametrix.com', 
   'ICD', 
   'R41.82', 
   'This code appears to be too general. Consider using a more specific subcategory.'),
  
  -- CPT-specific comment
  ('ucsfhs.ucsf|radiology|app|acc.10025921933|c180290788|p180303533|prod', 
   'ryan.roessler@codametrix.com', 
   'CPT', 
   '99213', 
   'CPT level seems appropriate for complexity documented.');
*/

-- =============================================================================
-- Verification Queries
-- =============================================================================

-- Check table structure
-- DESCRIBE EXTENDED dev.argus.silver_coding_quality_case_comments;

-- Check table properties
-- SHOW TBLPROPERTIES dev.argus.silver_coding_quality_case_comments;

-- Count rows
-- SELECT COUNT(*) FROM dev.argus.silver_coding_quality_case_comments;

-- Check indexes
-- SHOW INDEXES ON dev.argus.silver_coding_quality_case_comments;

-- View all comments (recent first)
-- SELECT * FROM dev.argus.silver_coding_quality_case_comments ORDER BY created_at DESC LIMIT 10;

-- =============================================================================
-- Cleanup (use with caution!)
-- =============================================================================

-- Drop table (DESTRUCTIVE - removes all data and structure)
-- DROP TABLE IF EXISTS dev.argus.silver_coding_quality_case_comments;

-- Clear all data but keep table structure
-- TRUNCATE TABLE dev.argus.silver_coding_quality_case_comments;

