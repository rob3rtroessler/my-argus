-- Migration 012: Linked Documents
-- Store references to Google Docs that can be labeled with scopes/spheres

CREATE TABLE IF NOT EXISTS linked_documents (
    document_id TEXT PRIMARY KEY,           -- Google Drive file ID
    user_id INTEGER NOT NULL REFERENCES users(user_id),
    connected_account_id INTEGER REFERENCES connected_accounts(account_id),
    
    -- Document metadata from Google Drive
    title TEXT NOT NULL,
    mime_type TEXT,                          -- e.g., 'application/vnd.google-apps.document'
    description TEXT,
    icon_link TEXT,
    thumbnail_link TEXT,
    web_view_link TEXT,                      -- Link to open in browser
    created_time TIMESTAMPTZ,
    modified_time TIMESTAMPTZ,
    
    -- Argus classification
    scope_id TEXT REFERENCES scopes(scope_id),
    sphere_id TEXT REFERENCES spheres(sphere_id),
    
    -- User notes about this document
    notes TEXT,
    
    -- Include in AI context?
    include_in_context BOOLEAN DEFAULT true,
    
    -- Sync metadata
    first_linked_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    last_synced_at TIMESTAMPTZ,
    
    -- Soft delete
    archived_at TIMESTAMPTZ,
    
    CONSTRAINT fk_user FOREIGN KEY (user_id) REFERENCES users(user_id)
);

-- Indexes
CREATE INDEX IF NOT EXISTS idx_linked_docs_user ON linked_documents(user_id);
CREATE INDEX IF NOT EXISTS idx_linked_docs_scope ON linked_documents(scope_id);
CREATE INDEX IF NOT EXISTS idx_linked_docs_sphere ON linked_documents(sphere_id);
CREATE INDEX IF NOT EXISTS idx_linked_docs_account ON linked_documents(connected_account_id);

COMMENT ON TABLE linked_documents IS 'Google Docs/Drive files linked to Argus for reference and context';
COMMENT ON COLUMN linked_documents.include_in_context IS 'Whether to include this document content in Argus AI context';
