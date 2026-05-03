-- Context Items table for storing user's values, principles, intentions, reasoning, and style
-- These feed into the Argus AI context for personalized optimization

CREATE TABLE IF NOT EXISTS context_items (
    id VARCHAR(50) PRIMARY KEY,
    user_id BIGINT NOT NULL REFERENCES users(user_id),
    
    -- Type determines the hierarchy level:
    -- 1. 'value' - Highest order: Who do I want to be?
    -- 2. 'principle' - Second highest: General guiding principles
    -- 3. 'intention' - Goals: What do I want to achieve?
    -- 4. 'reasoning' - The how: How do I approach problems?
    -- 5. 'style' - Second part of how: What style do I apply?
    type VARCHAR(20) NOT NULL CHECK (type IN ('value', 'principle', 'intention', 'reasoning', 'style')),
    
    -- Content
    title VARCHAR(255) NOT NULL,
    content TEXT,
    examples TEXT[], -- For style items, example phrases/patterns
    
    -- Scope assignment (null = global, applies everywhere)
    scope_ids TEXT[], -- Array of scope IDs this applies to (empty = global)
    
    -- Ordering within type
    priority INTEGER DEFAULT 0,
    
    -- Active/inactive toggle
    is_active BOOLEAN DEFAULT TRUE,
    
    -- Timestamps
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- Index for fast lookups
CREATE INDEX IF NOT EXISTS idx_context_items_user_type ON context_items(user_id, type);
CREATE INDEX IF NOT EXISTS idx_context_items_active ON context_items(user_id, is_active);
