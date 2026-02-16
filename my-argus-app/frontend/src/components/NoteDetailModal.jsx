import React, { useState, useEffect, useMemo } from 'react';
import { Modal, Form } from 'react-bootstrap';
import { zettelService } from '@/services/storage';

/**
 * NoteDetailModal
 * 
 * Full Zettelkasten-style note editor with:
 * - Inline editing of title, content, tags
 * - Scope assignment
 * - Bidirectional linking (forward links + backlinks)
 * - Note types (fleeting, literature, permanent)
 * - Source/reference tracking
 * - Markdown preview
 */
const NoteDetailModal = ({ 
  show, 
  onHide, 
  noteId, 
  scopes = [], 
  allNotes = [],
  getScopeColor,
  onUpdate,
  onDelete,
}) => {
  const [note, setNote] = useState(null);
  const [isEditing, setIsEditing] = useState(false);
  const [showPreview, setShowPreview] = useState(false);
  const [showLinkSearch, setShowLinkSearch] = useState(false);
  const [linkSearchQuery, setLinkSearchQuery] = useState('');
  
  // Edit state
  const [editTitle, setEditTitle] = useState('');
  const [editContent, setEditContent] = useState('');
  const [editTags, setEditTags] = useState('');
  const [editScopeIds, setEditScopeIds] = useState([]);
  const [editType, setEditType] = useState('permanent');
  const [editSource, setEditSource] = useState('');

  // Load note when modal opens
  useEffect(() => {
    if (noteId && show) {
      const loadedNote = zettelService.getById(noteId);
      if (loadedNote) {
        setNote(loadedNote);
        setEditTitle(loadedNote.title || '');
        setEditContent(loadedNote.content || '');
        setEditTags(loadedNote.tags?.join(', ') || '');
        setEditScopeIds(loadedNote.scopeIds || []);
        setEditType(loadedNote.type || 'permanent');
        setEditSource(loadedNote.source || '');
      }
    }
  }, [noteId, show]);

  // Get backlinks (notes that link TO this note)
  const backlinks = useMemo(() => {
    if (!noteId) return [];
    return allNotes.filter(n => 
      n.linkedZettelIds && n.linkedZettelIds.includes(noteId)
    );
  }, [noteId, allNotes]);

  // Get forward links (notes this note links to)
  const forwardLinks = useMemo(() => {
    if (!note?.linkedZettelIds) return [];
    return note.linkedZettelIds
      .map(id => allNotes.find(n => n.id === id))
      .filter(Boolean);
  }, [note, allNotes]);

  // Search results for linking
  const linkSearchResults = useMemo(() => {
    if (!linkSearchQuery.trim()) return [];
    const query = linkSearchQuery.toLowerCase();
    return allNotes
      .filter(n => 
        n.id !== noteId && 
        !note?.linkedZettelIds?.includes(n.id) &&
        (n.title.toLowerCase().includes(query) || 
         n.content.toLowerCase().includes(query))
      )
      .slice(0, 5);
  }, [linkSearchQuery, allNotes, noteId, note]);

  const handleSave = () => {
    const tags = editTags
      .split(',')
      .map(t => t.trim().toLowerCase())
      .filter(t => t.length > 0);

    zettelService.update(noteId, {
      title: editTitle,
      content: editContent,
      tags,
      scopeIds: editScopeIds,
      type: editType,
      source: editSource,
    });

    setIsEditing(false);
    onUpdate?.();
    
    // Reload note
    const updated = zettelService.getById(noteId);
    setNote(updated);
  };

  const handleAddLink = (targetNoteId) => {
    zettelService.link(noteId, targetNoteId);
    setLinkSearchQuery('');
    setShowLinkSearch(false);
    onUpdate?.();
    
    // Reload note
    const updated = zettelService.getById(noteId);
    setNote(updated);
  };

  const handleRemoveLink = (targetNoteId) => {
    zettelService.unlink(noteId, targetNoteId);
    onUpdate?.();
    
    // Reload note
    const updated = zettelService.getById(noteId);
    setNote(updated);
  };

  const handleDelete = () => {
    if (window.confirm('Delete this note? This cannot be undone.')) {
      zettelService.delete(noteId);
      onDelete?.();
      onHide();
    }
  };

  const toggleScope = (scopeId) => {
    setEditScopeIds(prev => 
      prev.includes(scopeId) 
        ? prev.filter(id => id !== scopeId)
        : [...prev, scopeId]
    );
  };

  const formatDate = (dateStr) => {
    if (!dateStr) return '';
    return new Date(dateStr).toLocaleDateString('en-US', {
      month: 'short',
      day: 'numeric',
      year: 'numeric',
      hour: 'numeric',
      minute: '2-digit',
    });
  };

  const noteTypes = [
    { value: 'fleeting', label: 'Fleeting', icon: 'bi-lightning', desc: 'Quick capture, needs processing' },
    { value: 'literature', label: 'Literature', icon: 'bi-book', desc: 'From a source (book, article)' },
    { value: 'permanent', label: 'Permanent', icon: 'bi-gem', desc: 'Refined, standalone idea' },
  ];

  if (!note) return null;

  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      centered 
      size="lg"
      className="note-detail-modal"
      backdrop="static"
    >
      <div className="note-modal-content">
        {/* Header */}
        <div className="note-modal-header">
          <div className="note-type-badge" data-type={note.type || 'permanent'}>
            <i className={`bi ${noteTypes.find(t => t.value === (note.type || 'permanent'))?.icon}`}></i>
            {noteTypes.find(t => t.value === (note.type || 'permanent'))?.label}
          </div>
          <div className="note-modal-actions">
            {!isEditing ? (
              <>
                <button className="note-action-btn" onClick={() => setIsEditing(true)} title="Edit">
                  <i className="bi bi-pencil"></i>
                </button>
                <button className="note-action-btn danger" onClick={handleDelete} title="Delete">
                  <i className="bi bi-trash"></i>
                </button>
              </>
            ) : (
              <>
                <button className="note-action-btn" onClick={() => setIsEditing(false)}>
                  Cancel
                </button>
                <button className="note-action-btn primary" onClick={handleSave}>
                  Save
                </button>
              </>
            )}
            <button className="note-action-btn close" onClick={onHide}>
              <i className="bi bi-x-lg"></i>
            </button>
          </div>
        </div>

        {/* Main content */}
        <div className="note-modal-body">
          {/* Left: Content */}
          <div className="note-content-area">
            {isEditing ? (
              <>
                <input
                  type="text"
                  className="note-title-input"
                  value={editTitle}
                  onChange={(e) => setEditTitle(e.target.value)}
                  placeholder="Note title..."
                  autoFocus
                />
                <div className="note-content-editor">
                  <div className="editor-toolbar">
                    <button 
                      className={`toolbar-btn ${!showPreview ? 'active' : ''}`}
                      onClick={() => setShowPreview(false)}
                    >
                      Edit
                    </button>
                    <button 
                      className={`toolbar-btn ${showPreview ? 'active' : ''}`}
                      onClick={() => setShowPreview(true)}
                    >
                      Preview
                    </button>
                  </div>
                  {showPreview ? (
                    <div className="note-content-preview">
                      {editContent || <span className="text-muted">Nothing to preview</span>}
                    </div>
                  ) : (
                    <textarea
                      className="note-content-textarea"
                      value={editContent}
                      onChange={(e) => setEditContent(e.target.value)}
                      placeholder="Write your thoughts... (Markdown supported)"
                    />
                  )}
                </div>
              </>
            ) : (
              <>
                <h2 className="note-title-display">{note.title}</h2>
                <div className="note-content-display">
                  {note.content || <span className="text-muted">No content</span>}
                </div>
              </>
            )}
          </div>

          {/* Right: Metadata sidebar */}
          <div className="note-sidebar">
            {/* Scopes */}
            <div className="note-meta-section">
              <div className="meta-section-title">Scopes</div>
              {isEditing ? (
                <div className="scope-chips-edit">
                  {scopes.map(scope => {
                    const color = getScopeColor ? getScopeColor(scope) : scope.color;
                    const isSelected = editScopeIds.includes(scope.id);
                    return (
                      <button
                        key={scope.id}
                        className={`scope-chip ${isSelected ? 'selected' : ''}`}
                        style={{ '--scope-color': color }}
                        onClick={() => toggleScope(scope.id)}
                      >
                        <span className="scope-dot" style={{ background: color }}></span>
                        {scope.name}
                      </button>
                    );
                  })}
                </div>
              ) : (
                <div className="scope-chips">
                  {note.scopeIds?.length > 0 ? (
                    note.scopeIds.map(scopeId => {
                      const scope = scopes.find(s => s.id === scopeId);
                      if (!scope) return null;
                      const color = getScopeColor ? getScopeColor(scope) : scope.color;
                      return (
                        <span 
                          key={scopeId} 
                          className="scope-chip"
                          style={{ '--scope-color': color }}
                        >
                          <span className="scope-dot" style={{ background: color }}></span>
                          {scope.name}
                        </span>
                      );
                    })
                  ) : (
                    <span className="text-muted small">No scopes</span>
                  )}
                </div>
              )}
            </div>

            {/* Tags */}
            <div className="note-meta-section">
              <div className="meta-section-title">Tags</div>
              {isEditing ? (
                <input
                  type="text"
                  className="meta-input"
                  value={editTags}
                  onChange={(e) => setEditTags(e.target.value)}
                  placeholder="idea, question, reference"
                />
              ) : (
                <div className="tag-chips">
                  {note.tags?.length > 0 ? (
                    note.tags.map(tag => (
                      <span key={tag} className="tag-chip">#{tag}</span>
                    ))
                  ) : (
                    <span className="text-muted small">No tags</span>
                  )}
                </div>
              )}
            </div>

            {/* Note Type (edit mode only) */}
            {isEditing && (
              <div className="note-meta-section">
                <div className="meta-section-title">Note Type</div>
                <div className="note-type-select">
                  {noteTypes.map(type => (
                    <button
                      key={type.value}
                      className={`type-option ${editType === type.value ? 'selected' : ''}`}
                      onClick={() => setEditType(type.value)}
                      title={type.desc}
                    >
                      <i className={`bi ${type.icon}`}></i>
                      {type.label}
                    </button>
                  ))}
                </div>
              </div>
            )}

            {/* Source */}
            <div className="note-meta-section">
              <div className="meta-section-title">Source</div>
              {isEditing ? (
                <input
                  type="text"
                  className="meta-input"
                  value={editSource}
                  onChange={(e) => setEditSource(e.target.value)}
                  placeholder="Book, article, conversation..."
                />
              ) : (
                <span className={note.source ? '' : 'text-muted small'}>
                  {note.source || 'No source'}
                </span>
              )}
            </div>

            {/* Linked Notes */}
            <div className="note-meta-section links-section">
              <div className="meta-section-title">
                <span>Links</span>
                <button 
                  className="add-link-btn"
                  onClick={() => setShowLinkSearch(!showLinkSearch)}
                >
                  <i className="bi bi-plus"></i>
                </button>
              </div>
              
              {showLinkSearch && (
                <div className="link-search">
                  <input
                    type="text"
                    placeholder="Search notes to link..."
                    value={linkSearchQuery}
                    onChange={(e) => setLinkSearchQuery(e.target.value)}
                    autoFocus
                  />
                  {linkSearchResults.length > 0 && (
                    <div className="link-search-results">
                      {linkSearchResults.map(n => (
                        <button
                          key={n.id}
                          className="link-result"
                          onClick={() => handleAddLink(n.id)}
                        >
                          <span className="link-result-title">{n.title}</span>
                          <i className="bi bi-plus"></i>
                        </button>
                      ))}
                    </div>
                  )}
                </div>
              )}

              {forwardLinks.length > 0 && (
                <div className="links-group">
                  <div className="links-group-label">
                    <i className="bi bi-arrow-right"></i> Links to
                  </div>
                  {forwardLinks.map(linkedNote => (
                    <div key={linkedNote.id} className="linked-note">
                      <span className="linked-note-title">{linkedNote.title}</span>
                      <button 
                        className="unlink-btn"
                        onClick={() => handleRemoveLink(linkedNote.id)}
                        title="Remove link"
                      >
                        <i className="bi bi-x"></i>
                      </button>
                    </div>
                  ))}
                </div>
              )}

              {backlinks.length > 0 && (
                <div className="links-group">
                  <div className="links-group-label">
                    <i className="bi bi-arrow-left"></i> Linked from
                  </div>
                  {backlinks.map(linkedNote => (
                    <div key={linkedNote.id} className="linked-note backlink">
                      <span className="linked-note-title">{linkedNote.title}</span>
                    </div>
                  ))}
                </div>
              )}

              {forwardLinks.length === 0 && backlinks.length === 0 && !showLinkSearch && (
                <span className="text-muted small">No linked notes</span>
              )}
            </div>

            {/* Metadata */}
            <div className="note-meta-section">
              <div className="meta-section-title">Info</div>
              <div className="note-dates">
                <div className="date-row">
                  <span className="date-label">Created</span>
                  <span className="date-value">{formatDate(note.createdAt)}</span>
                </div>
                <div className="date-row">
                  <span className="date-label">Updated</span>
                  <span className="date-value">{formatDate(note.updatedAt)}</span>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>
    </Modal>
  );
};

export default NoteDetailModal;
