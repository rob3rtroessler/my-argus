import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Modal, Form, Spinner } from 'react-bootstrap';
import { zettelService } from '@/services/storage';
import NoteDetailModal from '@/components/NoteDetailModal';
import api from '@/services/api';

/**
 * ZettelkastenPage
 * 
 * Browse, create, and manage atomic notes.
 * Tile-based layout with header filters.
 */
const ZettelkastenPage = () => {
  const { 
    scopes,
    spheres,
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
  
  // Linked documents state
  const [showDocBrowser, setShowDocBrowser] = useState(false);
  const [driveFiles, setDriveFiles] = useState([]);
  const [linkedDocs, setLinkedDocs] = useState([]);
  const [loadingDrive, setLoadingDrive] = useState(false);
  const [driveSearch, setDriveSearch] = useState('');
  const [linkingDoc, setLinkingDoc] = useState(null); // Doc being linked (for classification)
  const [linkScopeId, setLinkScopeId] = useState(null);
  const [linkSphereId, setLinkSphereId] = useState(null);

  useEffect(() => {
    loadData();
    loadLinkedDocs();
  }, []);

  const loadData = () => {
    setZettel(zettelService.getAll());
  };
  
  const loadLinkedDocs = async () => {
    try {
      const docs = await api.get('/documents');
      setLinkedDocs(docs || []);
    } catch (err) {
      console.error('Failed to load linked docs:', err);
    }
  };
  
  const loadDriveFiles = async (searchQuery = '') => {
    setLoadingDrive(true);
    try {
      const params = {};
      if (searchQuery) params.query = searchQuery;
      const result = await api.get('/documents/drive', { params });
      setDriveFiles(result.files || []);
    } catch (err) {
      console.error('Failed to load drive files:', err);
      setDriveFiles([]);
    } finally {
      setLoadingDrive(false);
    }
  };
  
  const handleOpenDocBrowser = () => {
    setShowDocBrowser(true);
    loadDriveFiles();
  };
  
  const handleLinkDocument = async (file) => {
    // Open classification selection for this file
    setLinkingDoc(file);
    setLinkScopeId(null);
    setLinkSphereId(null);
  };
  
  const confirmLinkDocument = async () => {
    if (!linkingDoc) return;
    
    try {
      await api.post('/documents/link', {
        document_id: linkingDoc.id,
        title: linkingDoc.name,
        mime_type: linkingDoc.mimeType,
        description: linkingDoc.description,
        icon_link: linkingDoc.iconLink,
        thumbnail_link: linkingDoc.thumbnailLink,
        web_view_link: linkingDoc.webViewLink,
        created_time: linkingDoc.createdTime,
        modified_time: linkingDoc.modifiedTime,
        scope_id: linkScopeId || null,
        sphere_id: linkSphereId || null,
      });
      
      // Refresh lists
      await loadLinkedDocs();
      await loadDriveFiles(driveSearch);
      setLinkingDoc(null);
      setLinkScopeId(null);
      setLinkSphereId(null);
    } catch (err) {
      console.error('Failed to link document:', err);
      alert(err.message || 'Failed to link document');
    }
  };
  
  const handleUnlinkDocument = async (docId) => {
    if (!confirm('Unlink this document from Argus?')) return;
    
    try {
      await api.delete(`/documents/${docId}`);
      await loadLinkedDocs();
      await loadDriveFiles(driveSearch);
    } catch (err) {
      console.error('Failed to unlink document:', err);
    }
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

  // Filter linked documents by scope and search
  const filteredLinkedDocs = useMemo(() => {
    let filtered = [...linkedDocs];

    // Filter by search query
    if (searchQuery) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter(d =>
        d.title?.toLowerCase().includes(query) ||
        d.notes?.toLowerCase().includes(query)
      );
    }

    // Filter by scope (activeScopeFilter)
    if (activeScopeFilter) {
      filtered = filtered.filter(d => d.scope_id === activeScopeFilter);
    }

    // Sort by modified time (newest first)
    filtered.sort((a, b) => new Date(b.modified_time || b.first_linked_at) - new Date(a.modified_time || a.first_linked_at));

    return filtered;
  }, [linkedDocs, searchQuery, activeScopeFilter]);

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
            <span className="notes-tile-count">{filteredZettel.length + filteredLinkedDocs.length}</span>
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
              className="action-badge"
              onClick={handleOpenDocBrowser}
              title="Link a Google Doc or spreadsheet"
            >
              <i className="bi bi-file-earmark-plus"></i>
              Connect Doc
            </button>
            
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
          {filteredZettel.length === 0 && filteredLinkedDocs.length === 0 ? (
            <div className="notes-empty">
              <p>No notes found</p>
              <span>
                {(searchQuery || selectedTag || activeScopeFilter) 
                  ? 'Try adjusting your filters' 
                  : 'Create your first note or connect a document'}
              </span>
            </div>
          ) : (
            <div className="notes-grid">
              {/* Linked Documents */}
              {filteredLinkedDocs.map(doc => (
                <div 
                  key={`doc-${doc.document_id}`} 
                  className="note-card linked-doc-card"
                  onClick={() => window.open(doc.web_view_link, '_blank')}
                >
                  <div className="linked-doc-badge">
                    <i className={`bi ${
                      doc.mime_type?.includes('spreadsheet') ? 'bi-file-earmark-spreadsheet' :
                      doc.mime_type?.includes('document') ? 'bi-file-earmark-text' :
                      doc.mime_type?.includes('presentation') ? 'bi-file-earmark-slides' :
                      'bi-file-earmark'
                    }`}></i>
                    <span>
                      {doc.mime_type?.includes('spreadsheet') ? 'Sheet' :
                       doc.mime_type?.includes('document') ? 'Doc' :
                       doc.mime_type?.includes('presentation') ? 'Slides' :
                       'File'}
                    </span>
                  </div>
                  <h6 className="note-card-title">{doc.title}</h6>
                  {doc.notes && (
                    <div className="note-card-content">
                      {doc.notes.substring(0, 100)}
                      {doc.notes.length > 100 && '...'}
                    </div>
                  )}
                  <div className="note-card-footer">
                    <div className="note-card-scopes">
                      {doc.scope_id && (
                        <span
                          className="scope-dot"
                          style={{ backgroundColor: getScopeColorById(doc.scope_id) }}
                          title={getScopeName(doc.scope_id)}
                        ></span>
                      )}
                    </div>
                    <span className="note-card-date">
                      {doc.modified_time ? formatRelativeTime(doc.modified_time) : 'Linked'}
                    </span>
                  </div>
                  <button 
                    className="linked-doc-unlink"
                    onClick={(e) => {
                      e.stopPropagation();
                      handleUnlinkDocument(doc.document_id);
                    }}
                    title="Unlink document"
                  >
                    <i className="bi bi-x-lg"></i>
                  </button>
                </div>
              ))}
              
              {/* Regular Notes */}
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
      
      {/* Document Browser Modal */}
      <Modal show={showDocBrowser} onHide={() => { setShowDocBrowser(false); setLinkingDoc(null); }} centered size="lg">
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-google me-2"></i>
            Connect Google Document
          </Modal.Title>
        </Modal.Header>
        <Modal.Body style={{ maxHeight: '60vh', overflow: 'hidden', display: 'flex', flexDirection: 'column' }}>
          {/* Linking confirmation view */}
          {linkingDoc ? (
            <div className="link-doc-confirm">
              <div className="link-doc-info">
                <i className={`bi ${
                  linkingDoc.mimeType?.includes('spreadsheet') ? 'bi-file-earmark-spreadsheet' :
                  linkingDoc.mimeType?.includes('document') ? 'bi-file-earmark-text' :
                  linkingDoc.mimeType?.includes('presentation') ? 'bi-file-earmark-slides' :
                  'bi-file-earmark'
                } link-doc-icon`}></i>
                <div>
                  <h6>{linkingDoc.name}</h6>
                  <small className="text-muted">
                    {linkingDoc.modifiedTime && `Modified ${new Date(linkingDoc.modifiedTime).toLocaleDateString()}`}
                  </small>
                </div>
              </div>
              
              <Form.Group className="mt-3">
                <Form.Label>Sphere (optional)</Form.Label>
                <Form.Select 
                  size="sm"
                  value={linkSphereId || ''}
                  onChange={(e) => {
                    setLinkSphereId(e.target.value || null);
                    setLinkScopeId(null); // Reset scope when sphere changes
                  }}
                >
                  <option value="">Select sphere...</option>
                  {spheres?.map(sphere => (
                    <option key={sphere.id} value={sphere.id}>{sphere.name}</option>
                  ))}
                </Form.Select>
              </Form.Group>
              
              <Form.Group className="mt-3">
                <Form.Label>Scope (optional)</Form.Label>
                <div className="scope-select-chips">
                  {scopes
                    ?.filter(s => !linkSphereId || s.sphere_id === linkSphereId)
                    .map(scope => {
                      const isSelected = linkScopeId === scope.id;
                      const color = getScopeColor ? getScopeColor(scope) : scope.color;
                      return (
                        <button
                          key={scope.id}
                          type="button"
                          className={`scope-select-chip ${isSelected ? 'selected' : ''}`}
                          style={{ '--scope-color': color }}
                          onClick={() => setLinkScopeId(isSelected ? null : scope.id)}
                        >
                          <span className="scope-chip-dot" style={{ background: color }}></span>
                          {scope.name}
                        </button>
                      );
                    })}
                  {linkSphereId && scopes?.filter(s => s.sphere_id === linkSphereId).length === 0 && (
                    <span className="text-muted small">No scopes in this sphere</span>
                  )}
                </div>
              </Form.Group>
              
              <div className="mt-4 d-flex gap-2 justify-content-end">
                <button className="btn btn-outline-secondary" onClick={() => setLinkingDoc(null)}>
                  Back
                </button>
                <button className="btn btn-primary" onClick={confirmLinkDocument}>
                  <i className="bi bi-link-45deg me-1"></i>
                  Link Document
                </button>
              </div>
            </div>
          ) : (
            <>
              {/* Search */}
              <div className="doc-browser-search mb-3">
                <div className="input-group">
                  <span className="input-group-text"><i className="bi bi-search"></i></span>
                  <input
                    type="text"
                    className="form-control"
                    placeholder="Search your Google Drive..."
                    value={driveSearch}
                    onChange={(e) => setDriveSearch(e.target.value)}
                    onKeyDown={(e) => e.key === 'Enter' && loadDriveFiles(driveSearch)}
                  />
                  <button className="btn btn-outline-secondary" onClick={() => loadDriveFiles(driveSearch)}>
                    Search
                  </button>
                </div>
              </div>
              
              {/* Linked docs section */}
              {linkedDocs.length > 0 && (
                <div className="linked-docs-section mb-3">
                  <h6 className="text-muted mb-2">
                    <i className="bi bi-link-45deg me-1"></i>
                    Linked Documents ({linkedDocs.length})
                  </h6>
                  <div className="linked-docs-list">
                    {linkedDocs.map(doc => (
                      <div key={doc.document_id} className="linked-doc-item">
                        <i className="bi bi-file-earmark-text"></i>
                        <span className="linked-doc-title">{doc.title}</span>
                        {doc.scope_id && (
                          <span 
                            className="scope-dot" 
                            style={{ backgroundColor: getScopeColorById(doc.scope_id) }}
                            title={getScopeName(doc.scope_id)}
                          ></span>
                        )}
                        <a 
                          href={doc.web_view_link} 
                          target="_blank" 
                          rel="noopener noreferrer"
                          className="linked-doc-action"
                          title="Open in Google"
                        >
                          <i className="bi bi-box-arrow-up-right"></i>
                        </a>
                        <button 
                          className="linked-doc-action text-danger"
                          onClick={() => handleUnlinkDocument(doc.document_id)}
                          title="Unlink"
                        >
                          <i className="bi bi-x-lg"></i>
                        </button>
                      </div>
                    ))}
                  </div>
                </div>
              )}
              
              {/* Drive files */}
              <div className="drive-files-section" style={{ flex: 1, overflowY: 'auto' }}>
                <h6 className="text-muted mb-2">
                  <i className="bi bi-cloud me-1"></i>
                  Google Drive
                </h6>
                
                {loadingDrive ? (
                  <div className="text-center py-4">
                    <Spinner animation="border" size="sm" className="me-2" />
                    Loading files...
                  </div>
                ) : driveFiles.length === 0 ? (
                  <div className="text-center text-muted py-4">
                    <i className="bi bi-folder2-open d-block mb-2" style={{ fontSize: '2rem' }}></i>
                    {driveSearch ? 'No files found' : 'Search to find files'}
                  </div>
                ) : (
                  <div className="drive-files-list">
                    {driveFiles.map(file => (
                      <div 
                        key={file.id} 
                        className={`drive-file-item ${file.isLinked ? 'linked' : ''}`}
                      >
                        <i className={`bi ${
                          file.mimeType?.includes('spreadsheet') ? 'bi-file-earmark-spreadsheet text-success' :
                          file.mimeType?.includes('document') ? 'bi-file-earmark-text text-primary' :
                          file.mimeType?.includes('presentation') ? 'bi-file-earmark-slides text-warning' :
                          file.mimeType?.includes('folder') ? 'bi-folder text-secondary' :
                          'bi-file-earmark'
                        }`}></i>
                        <span className="drive-file-name">{file.name}</span>
                        <span className="drive-file-date">
                          {file.modifiedTime && new Date(file.modifiedTime).toLocaleDateString()}
                        </span>
                        {file.isLinked ? (
                          <span className="badge bg-success">Linked</span>
                        ) : (
                          <button 
                            className="btn btn-sm btn-outline-primary"
                            onClick={() => handleLinkDocument(file)}
                          >
                            <i className="bi bi-link-45deg"></i> Link
                          </button>
                        )}
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </>
          )}
        </Modal.Body>
      </Modal>
    </div>
  );
};

export default ZettelkastenPage;
