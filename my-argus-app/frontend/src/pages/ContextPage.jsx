import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Modal, Form } from 'react-bootstrap';
import { contextService } from '@/services/storage';

/**
 * ContextPage
 * 
 * Manage guiding principles, goals, communication style, 
 * reasoning patterns, and references - each in its own tile.
 */

const CONTEXT_TYPES = [
  { id: 'principle', label: 'Principles', icon: 'bi-heart', color: '#ec4899', description: 'Guiding values and beliefs' },
  { id: 'intention', label: 'Intentions', icon: 'bi-flag', color: '#f59e0b', description: 'Desired outcomes and aims' },
  { id: 'style', label: 'Style', icon: 'bi-chat-quote', color: '#6366f1', description: 'Communication patterns' },
  { id: 'reasoning', label: 'Reasoning', icon: 'bi-lightbulb', color: '#10b981', description: 'Mental models & frameworks' },
  { id: 'reference', label: 'References', icon: 'bi-bookmark', color: '#8b5cf6', description: 'Templates & examples' },
];

const ContextPage = () => {
  const { activeScopeFilter, getScopeColor, scopes } = useOutletContext() || {};
  
  const [contextItems, setContextItems] = useState([]);
  const [selectedItem, setSelectedItem] = useState(null);
  const [showDetailModal, setShowDetailModal] = useState(false);
  const [showCreateModal, setShowCreateModal] = useState(false);
  const [createType, setCreateType] = useState('principle');
  const [editMode, setEditMode] = useState(false);
  const [newItem, setNewItem] = useState({
    type: 'principle',
    title: '',
    content: '',
    scopeIds: [],
    targetDate: '',
    examples: [],
    source: '',
  });

  useEffect(() => {
    loadData();
  }, []);

  const loadData = () => {
    setContextItems(contextService.getAll());
  };

  const getScope = (scopeId) => scopes?.find(s => s.id === scopeId);

  // Group items by type
  const itemsByType = useMemo(() => {
    const grouped = {};
    CONTEXT_TYPES.forEach(type => {
      let items = contextItems.filter(c => c.type === type.id);
      if (activeScopeFilter) {
        items = items.filter(c => 
          c.scopeIds?.includes(activeScopeFilter) || 
          (c.scopeIds?.length === 0)
        );
      }
      grouped[type.id] = items.sort((a, b) => (a.priority || 0) - (b.priority || 0));
    });
    return grouped;
  }, [contextItems, activeScopeFilter]);

  const handleOpenCreate = (typeId) => {
    setCreateType(typeId);
    setNewItem({
      type: typeId,
      title: '',
      content: '',
      scopeIds: [],
      targetDate: '',
      examples: [],
      source: '',
    });
    setShowCreateModal(true);
  };

  const handleCreate = () => {
    if (!newItem.title.trim()) return;
    
    contextService.create({
      ...newItem,
      type: createType,
    });
    
    setShowCreateModal(false);
    loadData();
  };

  const handleOpenDetail = (item) => {
    setSelectedItem({ ...item });
    setEditMode(false);
    setShowDetailModal(true);
  };

  const handleUpdate = () => {
    if (!selectedItem) return;
    
    contextService.update(selectedItem.id, {
      title: selectedItem.title,
      content: selectedItem.content,
      scopeIds: selectedItem.scopeIds,
      targetDate: selectedItem.targetDate,
      progress: selectedItem.progress,
      examples: selectedItem.examples,
      source: selectedItem.source,
      isActive: selectedItem.isActive,
    });
    
    setEditMode(false);
    setShowDetailModal(false);
    loadData();
  };

  const handleDelete = (id) => {
    if (window.confirm('Delete this context item?')) {
      contextService.delete(id);
      setShowDetailModal(false);
      setSelectedItem(null);
      loadData();
    }
  };

  const handleToggleActive = (item, e) => {
    e.stopPropagation();
    contextService.update(item.id, { isActive: item.isActive === false });
    loadData();
  };

  // Context Item Card
  const ContextItem = ({ item, typeInfo }) => {
    const isGlobal = !item.scopeIds || item.scopeIds.length === 0;
    const itemScopes = item.scopeIds?.map(id => getScope(id)).filter(Boolean) || [];

    return (
      <div 
        className={`context-item ${item.isActive === false ? 'inactive' : ''}`}
        onClick={() => handleOpenDetail(item)}
      >
        <div className="context-item-main">
          <span className="context-item-title">{item.title}</span>
        </div>
        <div className="context-item-meta">
          {isGlobal ? (
            <i className="bi bi-globe2 context-item-global" title="Global"></i>
          ) : (
            <div className="context-item-scopes">
              {itemScopes.slice(0, 3).map(scope => (
                <span 
                  key={scope.id}
                  className="context-item-scope-dot"
                  style={{ background: getScopeColor ? getScopeColor(scope) : scope.color }}
                  title={scope.name}
                />
              ))}
            </div>
          )}
          {item.isActive === false && (
            <span className="context-item-inactive">off</span>
          )}
        </div>
      </div>
    );
  };

  // Context Type Tile
  const ContextTile = ({ typeInfo }) => {
    const items = itemsByType[typeInfo.id] || [];
    const activeCount = items.filter(i => i.isActive !== false).length;

    return (
      <div className="tile context-tile" style={{ '--type-color': typeInfo.color }}>
        <div className="tile-header">
          <div className="context-tile-title">
            <span className="tile-title">{typeInfo.label}</span>
            <span className="context-tile-count">{activeCount}</span>
          </div>
          <button 
            className="action-badge"
            onClick={() => handleOpenCreate(typeInfo.id)}
          >
            <i className="bi bi-plus"></i>
            Add
          </button>
        </div>
        
        <div className="tile-body context-tile-body">
          {items.length === 0 ? (
            <div className="context-tile-empty">
              <p>No {typeInfo.label.toLowerCase()} yet</p>
              <button onClick={() => handleOpenCreate(typeInfo.id)}>
                Add your first
              </button>
            </div>
          ) : (
            <div className="context-tile-list">
              {items.map(item => (
                <ContextItem key={item.id} item={item} typeInfo={typeInfo} />
              ))}
            </div>
          )}
        </div>
      </div>
    );
  };

  const selectedTypeInfo = selectedItem ? CONTEXT_TYPES.find(t => t.id === selectedItem.type) : null;
  const createTypeInfo = CONTEXT_TYPES.find(t => t.id === createType);

  return (
    <div className="context-page-container">
      <div className="context-tiles-grid">
        {CONTEXT_TYPES.map(typeInfo => (
          <ContextTile key={typeInfo.id} typeInfo={typeInfo} />
        ))}
      </div>

      {/* Detail Modal */}
      <Modal show={showDetailModal} onHide={() => setShowDetailModal(false)} centered size="lg">
        {selectedItem && selectedTypeInfo && (
          <>
            <Modal.Header closeButton>
              <Modal.Title>
                {editMode ? (
                  <input
                    type="text"
                    className="form-control form-control-sm"
                    value={selectedItem.title}
                    onChange={(e) => setSelectedItem({ ...selectedItem, title: e.target.value })}
                    autoFocus
                    style={{ maxWidth: '400px' }}
                  />
                ) : (
                  <span>{selectedItem.title}</span>
                )}
              </Modal.Title>
            </Modal.Header>
            <Modal.Body>
              {editMode ? (
                <Form>
                  <Form.Group className="mb-3">
                    <Form.Label>Content</Form.Label>
                    <Form.Control
                      as="textarea"
                      rows={8}
                      value={selectedItem.content}
                      onChange={(e) => setSelectedItem({ ...selectedItem, content: e.target.value })}
                      placeholder="Describe in detail... (supports markdown)"
                    />
                  </Form.Group>

                  {selectedItem.type === 'reference' && (
                    <Form.Group className="mb-3">
                      <Form.Label>Source</Form.Label>
                      <Form.Control
                        type="text"
                        value={selectedItem.source || ''}
                        onChange={(e) => setSelectedItem({ ...selectedItem, source: e.target.value })}
                        placeholder="Where does this come from?"
                      />
                    </Form.Group>
                  )}

                  <Form.Group className="mb-3">
                    <Form.Label>Applies to</Form.Label>
                    <div className="scope-select-chips">
                      <button
                        type="button"
                        className={`scope-select-chip global ${!selectedItem.scopeIds || selectedItem.scopeIds.length === 0 ? 'selected' : ''}`}
                        onClick={() => setSelectedItem({ ...selectedItem, scopeIds: [] })}
                      >
                        <i className="bi bi-globe2"></i>
                        Global
                      </button>
                      {scopes?.filter(s => s.status === 'active').map(scope => {
                        const isSelected = selectedItem.scopeIds?.includes(scope.id);
                        const color = getScopeColor ? getScopeColor(scope) : scope.color;
                        return (
                          <button
                            key={scope.id}
                            type="button"
                            className={`scope-select-chip ${isSelected ? 'selected' : ''}`}
                            style={{ '--scope-color': color }}
                            onClick={() => {
                              const scopeIds = selectedItem.scopeIds || [];
                              if (isSelected) {
                                setSelectedItem({ ...selectedItem, scopeIds: scopeIds.filter(id => id !== scope.id) });
                              } else {
                                setSelectedItem({ ...selectedItem, scopeIds: [...scopeIds, scope.id] });
                              }
                            }}
                          >
                            <span className="scope-chip-dot" style={{ background: color }}></span>
                            {scope.name}
                          </button>
                        );
                      })}
                    </div>
                  </Form.Group>

                  <Form.Group>
                    <Form.Check
                      type="switch"
                      label="Active"
                      checked={selectedItem.isActive !== false}
                      onChange={(e) => setSelectedItem({ ...selectedItem, isActive: e.target.checked })}
                    />
                  </Form.Group>
                </Form>
              ) : (
                <div className="context-detail-view">
                  <div className="context-detail-content">
                    {selectedItem.content.split('\n').map((line, i) => {
                      if (line.startsWith('**') && line.endsWith('**')) {
                        return <strong key={i}>{line.slice(2, -2)}</strong>;
                      }
                      if (line.startsWith('- ')) {
                        return <li key={i}>{line.slice(2)}</li>;
                      }
                      if (line.startsWith('# ')) {
                        return <h4 key={i}>{line.slice(2)}</h4>;
                      }
                      if (line.trim() === '') {
                        return <br key={i} />;
                      }
                      return <p key={i}>{line}</p>;
                    })}
                  </div>

                  {selectedItem.source && (
                    <div className="context-detail-meta mt-2">
                      <i className="bi bi-link-45deg me-2"></i>
                      Source: {selectedItem.source}
                    </div>
                  )}

                  <div className="context-detail-scopes mt-3">
                    <span className="small text-muted me-2">Applies to:</span>
                    {(!selectedItem.scopeIds || selectedItem.scopeIds.length === 0) ? (
                      <span className="badge bg-light text-dark">
                        <i className="bi bi-globe2 me-1"></i>
                        Global
                      </span>
                    ) : (
                      selectedItem.scopeIds.map(scopeId => {
                        const scope = getScope(scopeId);
                        if (!scope) return null;
                        return (
                          <span 
                            key={scopeId}
                            className="badge me-1"
                            style={{ 
                              background: `color-mix(in srgb, ${getScopeColor ? getScopeColor(scope) : scope.color} 20%, white)`,
                              color: getScopeColor ? getScopeColor(scope) : scope.color,
                            }}
                          >
                            {scope.name}
                          </span>
                        );
                      })
                    )}
                  </div>

                  {selectedItem.isActive === false && (
                    <div className="alert alert-secondary mt-3 mb-0 py-2">
                      <i className="bi bi-toggle-off me-2"></i>
                      This item is currently inactive
                    </div>
                  )}
                </div>
              )}
            </Modal.Body>
            <Modal.Footer className="d-flex justify-content-between">
              <button 
                className="btn btn-outline-danger btn-sm"
                onClick={() => handleDelete(selectedItem.id)}
              >
                <i className="bi bi-trash me-1"></i>
                Delete
              </button>
              <div className="d-flex gap-2">
                {editMode ? (
                  <>
                    <button className="btn btn-outline-secondary btn-sm" onClick={() => setEditMode(false)}>
                      Cancel
                    </button>
                    <button className="btn btn-primary btn-sm" onClick={handleUpdate}>
                      Save Changes
                    </button>
                  </>
                ) : (
                  <button className="btn btn-primary btn-sm" onClick={() => setEditMode(true)}>
                    <i className="bi bi-pencil me-1"></i>
                    Edit
                  </button>
                )}
              </div>
            </Modal.Footer>
          </>
        )}
      </Modal>

      {/* Create Modal */}
      <Modal show={showCreateModal} onHide={() => setShowCreateModal(false)} centered>
        <Modal.Header closeButton>
          <Modal.Title>
            New {createTypeInfo?.label.slice(0, -1)}
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Title</Form.Label>
              <Form.Control
                type="text"
                placeholder={`Name this ${createTypeInfo?.label.toLowerCase().slice(0, -1)}...`}
                value={newItem.title}
                onChange={(e) => setNewItem({ ...newItem, title: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Content</Form.Label>
              <Form.Control
                as="textarea"
                rows={5}
                placeholder="Describe in detail..."
                value={newItem.content}
                onChange={(e) => setNewItem({ ...newItem, content: e.target.value })}
              />
            </Form.Group>

            {createType === 'reference' && (
              <Form.Group className="mb-3">
                <Form.Label>Source</Form.Label>
                <Form.Control
                  type="text"
                  placeholder="Where does this come from?"
                  value={newItem.source}
                  onChange={(e) => setNewItem({ ...newItem, source: e.target.value })}
                />
              </Form.Group>
            )}

            <Form.Group className="mb-3">
              <Form.Label>Applies to</Form.Label>
              <div className="scope-select-chips">
                <button
                  type="button"
                  className={`scope-select-chip global ${newItem.scopeIds.length === 0 ? 'selected' : ''}`}
                  onClick={() => setNewItem({ ...newItem, scopeIds: [] })}
                >
                  <i className="bi bi-globe2"></i>
                  Global
                </button>
                {scopes?.filter(s => s.status === 'active').map(scope => {
                  const isSelected = newItem.scopeIds.includes(scope.id);
                  const color = getScopeColor ? getScopeColor(scope) : scope.color;
                  return (
                    <button
                      key={scope.id}
                      type="button"
                      className={`scope-select-chip ${isSelected ? 'selected' : ''}`}
                      style={{ '--scope-color': color }}
                      onClick={() => {
                        if (isSelected) {
                          setNewItem({ ...newItem, scopeIds: newItem.scopeIds.filter(id => id !== scope.id) });
                        } else {
                          setNewItem({ ...newItem, scopeIds: [...newItem.scopeIds, scope.id] });
                        }
                      }}
                    >
                      <span className="scope-chip-dot" style={{ background: color }}></span>
                      {scope.name}
                    </button>
                  );
                })}
              </div>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <button className="btn btn-outline-secondary" onClick={() => setShowCreateModal(false)}>
            Cancel
          </button>
          <button
            className="btn btn-primary"
            onClick={handleCreate}
            disabled={!newItem.title.trim()}
          >
            Create
          </button>
        </Modal.Footer>
      </Modal>
    </div>
  );
};

export default ContextPage;
