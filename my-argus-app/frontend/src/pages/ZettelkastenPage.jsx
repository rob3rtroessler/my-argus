import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Modal, Form } from 'react-bootstrap';
import { zettelService } from '@/services/storage';
import NoteDetailModal from '@/components/NoteDetailModal';

/**
 * ZettelkastenPage
 * 
 * Browse, create, and manage atomic notes.
 * Tile-based layout with header filters.
 */
const ZettelkastenPage = () => {
  const { 
    scopes, 
    activeScopeFilter,
    getScopeColor,
    allTags,
    selectedTag,
    setSelectedTag,
    refreshTags,
  } = useOutletContext() || {};
  
  const [searchQuery, setSearchQuery] = useState('');
  
  const [zettel, setZettel] = useState([]);
  const [showCreateModal, setShowCreateModal] = useState(false);
  const [showTagsDropdown, setShowTagsDropdown] = useState(false);
  const [selectedNoteId, setSelectedNoteId] = useState(null);
  const [newZettel, setNewZettel] = useState({
    title: '',
    content: '',
    tags: '',
    scopeIds: [],
  });

  useEffect(() => {
    loadData();
  }, []);

  const loadData = () => {
    setZettel(zettelService.getAll());
  };

  // Filtered zettel based on search, tag, and scope
  const filteredZettel = useMemo(() => {
    let filtered = [...zettel];

    // Filter by search query
    if (searchQuery) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter(z =>
        z.title.toLowerCase().includes(query) ||
        z.content.toLowerCase().includes(query)
      );
    }

    // Filter by tag
    if (selectedTag) {
      filtered = filtered.filter(z => z.tags && z.tags.includes(selectedTag));
    }

    // Filter by scope (activeScopeFilter)
    if (activeScopeFilter) {
      filtered = filtered.filter(z => z.scopeIds && z.scopeIds.includes(activeScopeFilter));
    }

    // Sort by updated date (newest first)
    filtered.sort((a, b) => new Date(b.updatedAt) - new Date(a.updatedAt));

    return filtered;
  }, [zettel, searchQuery, selectedTag, activeScopeFilter]);

  const handleCreateZettel = () => {
    const tags = newZettel.tags
      .split(',')
      .map(t => t.trim().toLowerCase())
      .filter(t => t.length > 0);

    zettelService.create({
      title: newZettel.title,
      content: newZettel.content,
      scopeIds: newZettel.scopeIds,
      tags,
    });

    setShowCreateModal(false);
    setNewZettel({ title: '', content: '', tags: '', scopeIds: [] });
    loadData();
    refreshTags?.();
  };

  const toggleScopeSelection = (scopeId) => {
    setNewZettel(prev => ({
      ...prev,
      scopeIds: prev.scopeIds.includes(scopeId)
        ? prev.scopeIds.filter(id => id !== scopeId)
        : [...prev.scopeIds, scopeId]
    }));
  };

  const formatRelativeTime = (dateStr) => {
    const date = new Date(dateStr);
    const now = new Date();
    const diffMs = now - date;
    const diffDays = Math.floor(diffMs / (1000 * 60 * 60 * 24));
    
    if (diffDays === 0) return 'Today';
    if (diffDays === 1) return 'Yesterday';
    if (diffDays < 7) return `${diffDays} days ago`;
    if (diffDays < 30) return `${Math.floor(diffDays / 7)} weeks ago`;
    return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  };

  const getScopeColorById = (scopeId) => {
    const scope = scopes?.find(s => s.id === scopeId);
    if (!scope) return '#6b7280';
    return getScopeColor ? getScopeColor(scope) : scope.color;
  };

  const getScopeName = (scopeId) => {
    const scope = scopes?.find(s => s.id === scopeId);
    return scope?.name || 'Unknown';
  };

  return (
    <div className="notes-page-container">
      <div className="tile notes-tile" id="notes-page-tile">
        {/* Tile Header */}
        <div className="tile-header notes-tile-header">
          <div className="notes-tile-title">
            <span className="tile-title">Notes</span>
            <span className="notes-tile-count">{filteredZettel.length}</span>
          </div>

          <div className="notes-tile-actions">
            {/* Search */}
            <div className="notes-search-input">
              <i className="bi bi-search"></i>
              <input
                type="text"
                placeholder="Search..."
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
              />
              {searchQuery && (
                <button className="search-clear" onClick={() => setSearchQuery('')}>
                  <i className="bi bi-x"></i>
                </button>
              )}
            </div>

            {/* Tags Dropdown */}
            {allTags && allTags.length > 0 && (
              <div className="notes-tags-dropdown-wrapper">
                <button 
                  className={`action-badge ${selectedTag ? 'has-selection' : ''}`}
                  onClick={() => setShowTagsDropdown(!showTagsDropdown)}
                >
                  <i className="bi bi-tag"></i>
                  {selectedTag ? `#${selectedTag}` : 'Tags'}
                  {selectedTag ? (
                    <span 
                      className="tag-clear-x"
                      onClick={(e) => {
                        e.stopPropagation();
                        setSelectedTag?.(null);
                      }}
                    >
                      <i className="bi bi-x"></i>
                    </span>
                  ) : (
                    <i className="bi bi-chevron-down"></i>
                  )}
                </button>
                
                {showTagsDropdown && (
                  <>
                    <div 
                      className="notes-tags-backdrop" 
                      onClick={() => setShowTagsDropdown(false)} 
                    />
                    <div className="notes-tags-dropdown">
                      <div className="tags-dropdown-header">
                        <span>Filter by tag</span>
                        {selectedTag && (
                          <button onClick={() => setSelectedTag?.(null)}>
                            Clear
                          </button>
                        )}
                      </div>
                      <div className="tags-dropdown-list">
                        {allTags.map(tag => (
                          <button
                            key={tag}
                            className={`tags-dropdown-item ${selectedTag === tag ? 'active' : ''}`}
                            onClick={() => {
                              setSelectedTag?.(selectedTag === tag ? null : tag);
                              setShowTagsDropdown(false);
                            }}
                          >
                            <span className="tag-name">#{tag}</span>
                            {selectedTag === tag && <i className="bi bi-check"></i>}
                          </button>
                        ))}
                      </div>
                    </div>
                  </>
                )}
              </div>
            )}

            <button 
              className="action-badge primary"
              onClick={() => setShowCreateModal(true)}
            >
              <i className="bi bi-plus"></i>
              New Note
            </button>
          </div>
        </div>

        {/* Tile Body - Notes Grid */}
        <div className="tile-body notes-tile-body">
          {filteredZettel.length === 0 ? (
            <div className="notes-empty">
              <p>No notes found</p>
              <span>
                {(searchQuery || selectedTag || activeScopeFilter) 
                  ? 'Try adjusting your filters' 
                  : 'Create your first note'}
              </span>
            </div>
          ) : (
            <div className="notes-grid">
              {filteredZettel.map(z => (
                <div 
                  key={z.id} 
                  className="note-card"
                  onClick={() => setSelectedNoteId(z.id)}
                >
                  <h6 className="note-card-title">{z.title}</h6>
                  <div className="note-card-content">
                    {z.content.substring(0, 120)}
                    {z.content.length > 120 && '...'}
                  </div>
                  <div className="note-card-footer">
                    <div className="note-card-scopes">
                      {z.scopeIds && z.scopeIds.map(sid => (
                        <span
                          key={sid}
                          className="scope-dot"
                          style={{ backgroundColor: getScopeColorById(sid) }}
                          title={getScopeName(sid)}
                        ></span>
                      ))}
                    </div>
                    <div className="note-card-tags">
                      {z.tags && z.tags.slice(0, 2).map(tag => (
                        <button 
                          key={tag} 
                          className="note-tag"
                          onClick={(e) => {
                            e.stopPropagation();
                            setSelectedTag?.(selectedTag === tag ? null : tag);
                          }}
                        >
                          #{tag}
                        </button>
                      ))}
                    </div>
                    <span className="note-card-date">{formatRelativeTime(z.updatedAt)}</span>
                  </div>
                  {z.linkedZettelIds && z.linkedZettelIds.length > 0 && (
                    <div className="note-card-links">
                      <i className="bi bi-link-45deg"></i>
                      {z.linkedZettelIds.length}
                    </div>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      </div>

      {/* Create Modal */}
      <Modal show={showCreateModal} onHide={() => setShowCreateModal(false)} centered size="lg">
        <Modal.Header closeButton>
          <Modal.Title>New Note</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Title</Form.Label>
              <Form.Control
                type="text"
                placeholder="Note title"
                value={newZettel.title}
                onChange={(e) => setNewZettel({ ...newZettel, title: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Content</Form.Label>
              <Form.Control
                as="textarea"
                rows={8}
                placeholder="Write your thoughts... (Markdown supported)"
                value={newZettel.content}
                onChange={(e) => setNewZettel({ ...newZettel, content: e.target.value })}
                style={{ fontFamily: 'monospace', fontSize: '0.9rem' }}
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Scopes</Form.Label>
              <div className="scope-select-chips">
                {scopes?.map(scope => {
                  const isSelected = newZettel.scopeIds.includes(scope.id);
                  const color = getScopeColor ? getScopeColor(scope) : scope.color;
                  return (
                    <button
                      key={scope.id}
                      type="button"
                      className={`scope-select-chip ${isSelected ? 'selected' : ''}`}
                      style={{ '--scope-color': color }}
                      onClick={() => toggleScopeSelection(scope.id)}
                    >
                      <span className="scope-chip-dot" style={{ background: color }}></span>
                      {scope.name}
                    </button>
                  );
                })}
                {(!scopes || scopes.length === 0) && (
                  <span className="text-muted small">No scopes yet. Create one first.</span>
                )}
              </div>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Tags</Form.Label>
              <Form.Control
                type="text"
                placeholder="idea, question, reference (comma separated)"
                value={newZettel.tags}
                onChange={(e) => setNewZettel({ ...newZettel, tags: e.target.value })}
              />
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <button className="btn btn-outline-secondary" onClick={() => setShowCreateModal(false)}>
            Cancel
          </button>
          <button
            className="btn btn-primary"
            onClick={handleCreateZettel}
            disabled={!newZettel.title.trim()}
          >
            Create Note
          </button>
        </Modal.Footer>
      </Modal>

      {/* Note Detail Modal */}
      <NoteDetailModal
        show={!!selectedNoteId}
        onHide={() => setSelectedNoteId(null)}
        noteId={selectedNoteId}
        scopes={scopes}
        allNotes={zettel}
        getScopeColor={getScopeColor}
        onUpdate={() => {
          loadData();
          refreshTags?.();
        }}
        onDelete={() => {
          loadData();
          refreshTags?.();
        }}
      />
    </div>
  );
};

export default ZettelkastenPage;
