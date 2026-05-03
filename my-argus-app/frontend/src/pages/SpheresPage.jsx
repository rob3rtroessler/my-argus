import React, { useState, useEffect } from 'react';
import { Link, useOutletContext } from 'react-router-dom';
import { Button, Modal, Form } from 'react-bootstrap';
import { sphereApiService, scopeApiService } from '@/services/sphereApiService';
import { 
  sphereService,
  scopeService,
  seedDemoData,
  eventService,
  taskService,
  zettelService,
  messageService,
} from '@/services/storage';
import TileLoader from '@/components/ui/TileLoader';

// Available colors
const COLORS = [
  { value: '#6366f1', name: 'Indigo' },
  { value: '#8b5cf6', name: 'Purple' },
  { value: '#ec4899', name: 'Pink' },
  { value: '#ef4444', name: 'Red' },
  { value: '#f97316', name: 'Orange' },
  { value: '#f59e0b', name: 'Amber' },
  { value: '#eab308', name: 'Yellow' },
  { value: '#84cc16', name: 'Lime' },
  { value: '#10b981', name: 'Green' },
  { value: '#14b8a6', name: 'Teal' },
  { value: '#06b6d4', name: 'Cyan' },
  { value: '#0ea5e9', name: 'Sky' },
  { value: '#3b82f6', name: 'Blue' },
  { value: '#a51c30', name: 'Crimson' },
  { value: '#6b7280', name: 'Gray' },
];

// Available icons - organized by category for meaningful selection
const SPHERE_ICON_CATEGORIES = [
  {
    name: 'Work & Career',
    icons: [
      { icon: 'bi-briefcase', label: 'Briefcase' },
      { icon: 'bi-building', label: 'Building' },
      { icon: 'bi-building-gear', label: 'Operations' },
      { icon: 'bi-laptop', label: 'Laptop' },
      { icon: 'bi-code-slash', label: 'Code' },
      { icon: 'bi-graph-up', label: 'Growth' },
      { icon: 'bi-kanban', label: 'Kanban' },
      { icon: 'bi-clipboard-data', label: 'Data' },
    ],
  },
  {
    name: 'Education & Learning',
    icons: [
      { icon: 'bi-mortarboard', label: 'Graduation' },
      { icon: 'bi-book', label: 'Book' },
      { icon: 'bi-journal-text', label: 'Journal' },
      { icon: 'bi-lightbulb', label: 'Ideas' },
      { icon: 'bi-pencil-square', label: 'Writing' },
      { icon: 'bi-translate', label: 'Languages' },
    ],
  },
  {
    name: 'Home & Living',
    icons: [
      { icon: 'bi-house', label: 'Home' },
      { icon: 'bi-house-door', label: 'House Door' },
      { icon: 'bi-house-heart', label: 'Home Heart' },
      { icon: 'bi-tools', label: 'Tools' },
      { icon: 'bi-hammer', label: 'Projects' },
      { icon: 'bi-flower1', label: 'Garden' },
    ],
  },
  {
    name: 'Health & Fitness',
    icons: [
      { icon: 'bi-heart-pulse', label: 'Health' },
      { icon: 'bi-activity', label: 'Activity' },
      { icon: 'bi-bicycle', label: 'Cycling' },
      { icon: 'bi-dribbble', label: 'Sports' },
      { icon: 'bi-cup-hot', label: 'Nutrition' },
      { icon: 'bi-moon-stars', label: 'Sleep' },
    ],
  },
  {
    name: 'Family & Social',
    icons: [
      { icon: 'bi-people', label: 'People' },
      { icon: 'bi-person-heart', label: 'Family' },
      { icon: 'bi-hearts', label: 'Love' },
      { icon: 'bi-emoji-smile', label: 'Friends' },
      { icon: 'bi-gift', label: 'Gifts' },
      { icon: 'bi-balloon', label: 'Celebrations' },
    ],
  },
  {
    name: 'Finance & Money',
    icons: [
      { icon: 'bi-wallet2', label: 'Wallet' },
      { icon: 'bi-cash-stack', label: 'Cash' },
      { icon: 'bi-piggy-bank', label: 'Savings' },
      { icon: 'bi-graph-up-arrow', label: 'Investments' },
      { icon: 'bi-credit-card', label: 'Cards' },
      { icon: 'bi-bank', label: 'Banking' },
    ],
  },
  {
    name: 'Travel & Adventure',
    icons: [
      { icon: 'bi-globe-americas', label: 'World' },
      { icon: 'bi-airplane', label: 'Travel' },
      { icon: 'bi-compass', label: 'Explore' },
      { icon: 'bi-map', label: 'Map' },
      { icon: 'bi-car-front', label: 'Driving' },
      { icon: 'bi-backpack', label: 'Adventure' },
    ],
  },
  {
    name: 'Creativity & Arts',
    icons: [
      { icon: 'bi-palette', label: 'Art' },
      { icon: 'bi-music-note-beamed', label: 'Music' },
      { icon: 'bi-camera', label: 'Photography' },
      { icon: 'bi-film', label: 'Film' },
      { icon: 'bi-brush', label: 'Design' },
      { icon: 'bi-vector-pen', label: 'Illustration' },
    ],
  },
  {
    name: 'Spiritual & Personal',
    icons: [
      { icon: 'bi-star', label: 'Goals' },
      { icon: 'bi-sun', label: 'Mindfulness' },
      { icon: 'bi-flower2', label: 'Growth' },
      { icon: 'bi-yin-yang', label: 'Balance' },
      { icon: 'bi-infinity', label: 'Purpose' },
      { icon: 'bi-award', label: 'Achievement' },
    ],
  },
];


/**
 * SpheresPage
 * 
 * Overview of all Spheres and their Scopes in tile-card style.
 */
const SpheresPage = () => {
  const { spheres, scopes, loading, apiError, refreshData, getScopeColor } = useOutletContext() || { spheres: [], scopes: [], loading: false };
  
  // Stats for scopes
  const [scopeStats, setScopeStats] = useState({});
  
  // Modal state
  const [showSphereModal, setShowSphereModal] = useState(false);
  const [showEditSphereModal, setShowEditSphereModal] = useState(false);
  const [showScopeModal, setShowScopeModal] = useState(false);
  const [showEditScopeModal, setShowEditScopeModal] = useState(false);
  const [selectedSphereId, setSelectedSphereId] = useState(null);
  
  const [newSphere, setNewSphere] = useState({
    name: '',
    description: '',
    color: '#6366f1',
    icon: 'bi-briefcase',
  });
  
  const [editSphere, setEditSphere] = useState({
    id: null,
    name: '',
    description: '',
    color: '#6366f1',
    icon: 'bi-briefcase',
  });
  
  const [newScope, setNewScope] = useState({
    name: '',
    description: '',
    color: '',
    keywords: '',
  });
  
  const [editScope, setEditScope] = useState({
    id: null,
    name: '',
    description: '',
    color: '',
    keywords: '',
    sharedWith: [],
    status: 'active',
  });

  // Load stats for all scopes from API
  useEffect(() => {
    const loadStats = async () => {
      try {
        const apiStats = await scopeApiService.getStats();
        // Transform API stats to match our expected format
        const stats = {};
        for (const [scopeId, data] of Object.entries(apiStats)) {
          stats[scopeId] = {
            tasks: data.openTasks || 0,
            events: 0, // TODO: Add events when we have calendar API
            notes: 0,  // TODO: Add notes when we have notes API
            messages: 0, // TODO: Add messages when we have messages API
            total: data.openTasks || 0,
          };
        }
        setScopeStats(stats);
      } catch (error) {
        console.error('Failed to load scope stats:', error);
      }
    };
    loadStats();
  }, [scopes]);

  const [isCreating, setIsCreating] = useState(false);

  const handleCreateSphere = async () => {
    if (!newSphere.name.trim() || isCreating) return;
    
    setIsCreating(true);
    try {
      await sphereApiService.create({
        name: newSphere.name.trim(),
        description: newSphere.description,
        color: newSphere.color,
        icon: newSphere.icon,
        aiPriorityWeight: 0.5,
      });
      setShowSphereModal(false);
      setNewSphere({ name: '', description: '', color: '#6366f1', icon: 'bi-briefcase' });
      refreshData?.();
    } catch (error) {
      console.error('Failed to create sphere:', error);
      alert('Failed to create sphere. Please try again.');
    } finally {
      setIsCreating(false);
    }
  };

  const handleOpenEditSphereModal = (sphere, e) => {
    e?.preventDefault();
    e?.stopPropagation();
    setEditSphere({
      id: sphere.id,
      name: sphere.name || '',
      description: sphere.description || '',
      color: sphere.color || '#6366f1',
      icon: sphere.icon || 'bi-briefcase',
    });
    setShowEditSphereModal(true);
  };

  const [isUpdatingSphere, setIsUpdatingSphere] = useState(false);

  const handleUpdateSphere = async () => {
    if (!editSphere.name.trim() || isUpdatingSphere) return;
    
    setIsUpdatingSphere(true);
    try {
      await sphereApiService.update(editSphere.id, {
        name: editSphere.name.trim(),
        description: editSphere.description,
        color: editSphere.color,
        icon: editSphere.icon,
      });
      setShowEditSphereModal(false);
      refreshData?.();
    } catch (error) {
      console.error('Failed to update sphere:', error);
      alert('Failed to update sphere. Please try again.');
    } finally {
      setIsUpdatingSphere(false);
    }
  };

  const [isDeletingSphere, setIsDeletingSphere] = useState(false);

  const handleDeleteSphere = async (id, e) => {
    e?.preventDefault();
    e?.stopPropagation();
    if (!window.confirm('Delete this sphere and all its scopes?')) return;
    
    setIsDeletingSphere(true);
    try {
      await sphereApiService.delete(id, true); // hard delete
      setShowEditSphereModal(false);
      refreshData?.();
    } catch (error) {
      console.error('Failed to delete sphere:', error);
      alert('Failed to delete sphere. Please try again.');
    } finally {
      setIsDeletingSphere(false);
    }
  };

  const handleOpenScopeModal = (sphereId) => {
    setSelectedSphereId(sphereId);
    setNewScope({
      name: '',
      description: '',
      color: '',
      keywords: '',
    });
    setShowScopeModal(true);
  };

  const [isCreatingScope, setIsCreatingScope] = useState(false);

  const handleCreateScope = async () => {
    if (!newScope.name.trim() || isCreatingScope) return;
    
    setIsCreatingScope(true);
    try {
      await scopeApiService.create({
        sphereId: selectedSphereId,
        name: newScope.name.trim(),
        description: newScope.description,
        color: newScope.color || null,
      });

      setShowScopeModal(false);
      setNewScope({ name: '', description: '', color: '', keywords: '' });
      refreshData?.();
    } catch (error) {
      console.error('Failed to create scope:', error);
      alert('Failed to create scope. Please try again.');
    } finally {
      setIsCreatingScope(false);
    }
  };

  const [isDeletingScope, setIsDeletingScope] = useState(false);

  const handleDeleteScope = async (id) => {
    if (!window.confirm('Delete this scope?')) return;
    
    setIsDeletingScope(true);
    try {
      await scopeApiService.delete(id, true); // hard delete
      setShowEditScopeModal(false);
      refreshData?.();
    } catch (error) {
      console.error('Failed to delete scope:', error);
      alert('Failed to delete scope. Please try again.');
    } finally {
      setIsDeletingScope(false);
    }
  };

  const handleOpenEditScopeModal = (scope, e) => {
    e?.preventDefault();
    e?.stopPropagation();
    setEditScope({
      id: scope.id,
      sphereId: scope.sphereId,
      name: scope.name || '',
      description: scope.description || '',
      color: scope.color || '',
      keywords: (scope.keywords || []).join(', '),
      sharedWith: scope.sharedWith || [],
      status: scope.status || 'active',
    });
    setShowEditScopeModal(true);
  };

  const [isUpdatingScope, setIsUpdatingScope] = useState(false);

  const handleUpdateScope = async () => {
    if (!editScope.name.trim() || isUpdatingScope) return;
    
    setIsUpdatingScope(true);
    try {
      await scopeApiService.update(editScope.id, {
        name: editScope.name.trim(),
        description: editScope.description,
        color: editScope.color,  // Send empty string to clear, or color value
      });
      setShowEditScopeModal(false);
      refreshData?.();
    } catch (error) {
      console.error('Failed to update scope:', error);
      alert('Failed to update scope. Please try again.');
    } finally {
      setIsUpdatingScope(false);
    }
  };

  const handleSeedDemo = () => {
    seedDemoData();
    refreshData?.();
  };

  const getScopesForSphere = (sphereId) => {
    return scopes.filter(s => s.sphereId === sphereId && s.status === 'active');
  };

  const ScopeCard = ({ scope, sphereColor }) => {
    const scopeColor = getScopeColor ? getScopeColor(scope) : scope.color || sphereColor;
    const isShared = scope.sharedWith && scope.sharedWith.length > 0;
    const stats = scopeStats[scope.id] || {};

    return (
      <Link 
        to={`/scopes/${scope.id}`}
        className="scope-overview-card"
        style={{ '--scope-color': scopeColor }}
      >
        <div className="scope-overview-header">
          <div className="scope-overview-info">
            <h4 className="scope-overview-name">{scope.name}</h4>
            {scope.description && (
              <p className="scope-overview-desc">{scope.description}</p>
            )}
          </div>
          {isShared && (
            <i className="bi bi-people-fill scope-overview-shared" title="Shared"></i>
          )}
          <button
            className="scope-overview-edit"
            onClick={(e) => handleOpenEditScopeModal(scope, e)}
            title="Edit scope"
          >
            <i className="bi bi-pencil"></i>
          </button>
        </div>
        
        <div className="scope-overview-stats">
          {stats.tasks > 0 && (
            <span className="scope-stat">
              <i className="bi bi-check2-square"></i>
              {stats.tasks}
            </span>
          )}
          {stats.events > 0 && (
            <span className="scope-stat">
              <i className="bi bi-calendar3"></i>
              {stats.events}
            </span>
          )}
          {stats.notes > 0 && (
            <span className="scope-stat">
              <i className="bi bi-journal-text"></i>
              {stats.notes}
            </span>
          )}
          {stats.messages > 0 && (
            <span className="scope-stat">
              <i className="bi bi-chat-dots"></i>
              {stats.messages}
            </span>
          )}
          {stats.total === 0 && (
            <span className="scope-stat muted">No items yet</span>
          )}
        </div>
      </Link>
    );
  };

  return (
    <div className="spheres-page-container">
      <div className="tile spheres-tile" id="spheres-page-tile">
        {/* Tile Header */}
        <div className="tile-header">
          <span className="tile-title">Spheres & Scopes</span>
          
          <div className="spheres-tile-actions">
            {spheres.length === 0 && (
              <button className="action-badge" onClick={handleSeedDemo}>
                <i className="bi bi-magic"></i>
                Load Demo
              </button>
            )}
            <button className="action-badge primary" onClick={() => setShowSphereModal(true)}>
              <i className="bi bi-plus"></i>
              New Sphere
            </button>
          </div>
        </div>

        {/* Tile Body */}
        <div className="tile-body spheres-tile-body">
          {loading ? (
            <TileLoader text="Loading spheres..." size="lg" />
          ) : apiError ? (
            <div className="spheres-empty">
              <i className="bi bi-exclamation-triangle" style={{ color: '#ef4444' }}></i>
              <h4>Failed to load</h4>
              <p>{apiError}</p>
              <Button variant="outline-primary" onClick={refreshData}>
                <i className="bi bi-arrow-repeat me-1"></i>
                Try Again
              </Button>
            </div>
          ) : spheres.length === 0 ? (
            <div className="spheres-empty">
              <i className="bi bi-diagram-3"></i>
              <h4>No spheres yet</h4>
              <p>Create your first sphere to start organizing your life.</p>
              <Button variant="primary" onClick={() => setShowSphereModal(true)}>
                <i className="bi bi-plus-lg me-1"></i>
                Create First Sphere
              </Button>
            </div>
          ) : (
            <div className="spheres-grid">
              {spheres.map(sphere => {
                const sphereScopes = getScopesForSphere(sphere.id);
                
                return (
                  <div key={sphere.id} className="sphere-section" style={{ '--sphere-color': sphere.color }}>
                    <div className="sphere-section-header">
                      <div className="sphere-section-icon">
                        <i className={sphere.icon}></i>
                      </div>
                      <div className="sphere-section-info">
                        <h3 className="sphere-section-name">{sphere.name}</h3>
                        {sphere.description && (
                          <p className="sphere-section-desc">{sphere.description}</p>
                        )}
                      </div>
                      <div className="sphere-section-actions">
                        <button
                          className="sphere-section-btn"
                          onClick={() => handleOpenScopeModal(sphere.id)}
                          title="Add scope"
                        >
                          <i className="bi bi-plus-circle"></i>
                        </button>
                        <button
                          className="sphere-section-btn"
                          onClick={(e) => handleOpenEditSphereModal(sphere, e)}
                          title="Edit sphere"
                        >
                          <i className="bi bi-pencil"></i>
                        </button>
                        <button
                          className="sphere-section-btn danger"
                          onClick={(e) => handleDeleteSphere(sphere.id, e)}
                          title="Delete sphere"
                        >
                          <i className="bi bi-trash"></i>
                        </button>
                      </div>
                    </div>
                    
                    <div className="sphere-scopes-grid">
                      {sphereScopes.length === 0 ? (
                        <div className="sphere-scopes-empty">
                          <span>No active scopes</span>
                          <button onClick={() => handleOpenScopeModal(sphere.id)}>
                            <i className="bi bi-plus me-1"></i>Add scope
                          </button>
                        </div>
                      ) : (
                        sphereScopes.map(scope => (
                          <ScopeCard 
                            key={scope.id} 
                            scope={scope} 
                            sphereColor={sphere.color}
                          />
                        ))
                      )}
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {/* Create Sphere Modal */}
      <Modal show={showSphereModal} onHide={() => setShowSphereModal(false)} centered>
        <Modal.Header closeButton>
          <Modal.Title>Create New Sphere</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Name</Form.Label>
              <Form.Control
                type="text"
                placeholder="e.g., Work, Health, Family"
                value={newSphere.name}
                onChange={(e) => setNewSphere({ ...newSphere, name: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this life domain about?"
                value={newSphere.description}
                onChange={(e) => setNewSphere({ ...newSphere, description: e.target.value })}
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Color</Form.Label>
              <div className="color-picker">
                {COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${newSphere.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setNewSphere({ ...newSphere, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Icon</Form.Label>
              <div className="icon-picker-categories">
                {SPHERE_ICON_CATEGORIES.map(category => (
                  <div key={category.name} className="icon-category">
                    <div className="icon-category-name">{category.name}</div>
                    <div className="icon-category-icons">
                      {category.icons.map(({ icon, label }) => (
                        <button
                          key={icon}
                          type="button"
                          className={`icon-option ${newSphere.icon === icon ? 'selected' : ''}`}
                          onClick={() => setNewSphere({ ...newSphere, icon })}
                          style={{ 
                            color: newSphere.icon === icon ? newSphere.color : undefined,
                            borderColor: newSphere.icon === icon ? newSphere.color : undefined,
                          }}
                          title={label}
                        >
                          <i className={icon}></i>
                        </button>
                      ))}
                    </div>
                  </div>
                ))}
              </div>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="outline-secondary" onClick={() => setShowSphereModal(false)} disabled={isCreating}>
            Cancel
          </Button>
          <Button 
            variant="primary" 
            onClick={handleCreateSphere}
            disabled={!newSphere.name.trim() || isCreating}
          >
            {isCreating ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                Creating...
              </>
            ) : (
              'Create Sphere'
            )}
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Edit Sphere Modal */}
      <Modal show={showEditSphereModal} onHide={() => setShowEditSphereModal(false)} centered>
        <Modal.Header closeButton>
          <Modal.Title>Edit Sphere</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Name</Form.Label>
              <Form.Control
                type="text"
                placeholder="e.g., Work, Health, Family"
                value={editSphere.name}
                onChange={(e) => setEditSphere({ ...editSphere, name: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this life domain about?"
                value={editSphere.description}
                onChange={(e) => setEditSphere({ ...editSphere, description: e.target.value })}
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Color</Form.Label>
              <div className="color-picker">
                {COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${editSphere.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setEditSphere({ ...editSphere, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Icon</Form.Label>
              <div className="icon-picker-categories">
                {SPHERE_ICON_CATEGORIES.map(category => (
                  <div key={category.name} className="icon-category">
                    <div className="icon-category-name">{category.name}</div>
                    <div className="icon-category-icons">
                      {category.icons.map(({ icon, label }) => (
                        <button
                          key={icon}
                          type="button"
                          className={`icon-option ${editSphere.icon === icon ? 'selected' : ''}`}
                          onClick={() => setEditSphere({ ...editSphere, icon })}
                          style={{ 
                            color: editSphere.icon === icon ? editSphere.color : undefined,
                            borderColor: editSphere.icon === icon ? editSphere.color : undefined,
                          }}
                          title={label}
                        >
                          <i className={icon}></i>
                        </button>
                      ))}
                    </div>
                  </div>
                ))}
              </div>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer className="d-flex justify-content-between">
          <Button 
            variant="outline-danger" 
            onClick={(e) => handleDeleteSphere(editSphere.id, e)}
            disabled={isUpdatingSphere || isDeletingSphere}
          >
            {isDeletingSphere ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                Deleting...
              </>
            ) : (
              <>
                <i className="bi bi-trash me-1"></i>
                Delete
              </>
            )}
          </Button>
          <div>
            <Button 
              variant="outline-secondary" 
              onClick={() => setShowEditSphereModal(false)} 
              disabled={isUpdatingSphere || isDeletingSphere}
              className="me-2"
            >
              Cancel
            </Button>
            <Button 
              variant="primary" 
              onClick={handleUpdateSphere}
              disabled={!editSphere.name.trim() || isUpdatingSphere || isDeletingSphere}
            >
              {isUpdatingSphere ? (
                <>
                  <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                  Saving...
                </>
              ) : (
                'Save Changes'
              )}
            </Button>
          </div>
        </Modal.Footer>
      </Modal>

      {/* Create Scope Modal */}
      <Modal show={showScopeModal} onHide={() => setShowScopeModal(false)} centered>
        <Modal.Header closeButton>
          <Modal.Title>
            Add Scope to {spheres.find(s => s.id === selectedSphereId)?.name}
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Name</Form.Label>
              <Form.Control
                type="text"
                placeholder="e.g., Q1 Release, ACL Recovery, Kitchen Renovation"
                value={newScope.name}
                onChange={(e) => setNewScope({ ...newScope, name: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this focus/project about?"
                value={newScope.description}
                onChange={(e) => setNewScope({ ...newScope, description: e.target.value })}
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Keywords (for auto-matching)</Form.Label>
              <Form.Control
                type="text"
                placeholder="meeting, deadline, physio (comma separated)"
                value={newScope.keywords}
                onChange={(e) => setNewScope({ ...newScope, keywords: e.target.value })}
              />
              <Form.Text className="text-muted">
                Notes and events containing these words may be suggested for this scope.
              </Form.Text>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Custom Color (optional)</Form.Label>
              <div className="color-picker">
                <button
                  type="button"
                  className={`color-option ${!newScope.color ? 'selected' : ''}`}
                  style={{ 
                    backgroundColor: spheres.find(s => s.id === selectedSphereId)?.color,
                    opacity: !newScope.color ? 1 : 0.5,
                  }}
                  onClick={() => setNewScope({ ...newScope, color: '' })}
                  title="Inherit from sphere"
                />
                {COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${newScope.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setNewScope({ ...newScope, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>

          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="outline-secondary" onClick={() => setShowScopeModal(false)} disabled={isCreatingScope}>
            Cancel
          </Button>
          <Button 
            variant="primary" 
            onClick={handleCreateScope}
            disabled={!newScope.name.trim() || isCreatingScope}
          >
            {isCreatingScope ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                Creating...
              </>
            ) : (
              'Add Scope'
            )}
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Edit Scope Modal */}
      <Modal show={showEditScopeModal} onHide={() => setShowEditScopeModal(false)} centered>
        <Modal.Header closeButton>
          <Modal.Title>Edit Scope</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Name</Form.Label>
              <Form.Control
                type="text"
                placeholder="Scope name"
                value={editScope.name}
                onChange={(e) => setEditScope({ ...editScope, name: e.target.value })}
                autoFocus
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this scope about?"
                value={editScope.description}
                onChange={(e) => setEditScope({ ...editScope, description: e.target.value })}
              />
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Keywords (for auto-matching)</Form.Label>
              <Form.Control
                type="text"
                placeholder="meeting, deadline, physio (comma separated)"
                value={editScope.keywords}
                onChange={(e) => setEditScope({ ...editScope, keywords: e.target.value })}
              />
              <Form.Text className="text-muted">
                Notes and events containing these words may be suggested for this scope.
              </Form.Text>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Color</Form.Label>
              <div className="color-picker">
                <button
                  type="button"
                  className={`color-option ${!editScope.color ? 'selected' : ''}`}
                  style={{ 
                    backgroundColor: spheres.find(s => s.id === editScope.sphereId)?.color || '#6366f1',
                    opacity: !editScope.color ? 1 : 0.5,
                  }}
                  onClick={() => setEditScope({ ...editScope, color: '' })}
                  title="Inherit from sphere"
                />
                {COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${editScope.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setEditScope({ ...editScope, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Status</Form.Label>
              <Form.Select
                value={editScope.status}
                onChange={(e) => setEditScope({ ...editScope, status: e.target.value })}
              >
                <option value="active">Active</option>
                <option value="completed">Completed</option>
                <option value="archived">Archived</option>
              </Form.Select>
            </Form.Group>

            <Form.Group className="mb-3">
              <Form.Label>Share with (email addresses)</Form.Label>
              <Form.Control
                type="text"
                placeholder="email1@example.com, email2@example.com"
                value={(editScope.sharedWith || []).join(', ')}
                onChange={(e) => setEditScope({ 
                  ...editScope, 
                  sharedWith: e.target.value.split(',').map(s => s.trim()).filter(s => s.length > 0)
                })}
              />
              <Form.Text className="text-muted">
                Comma-separated list of email addresses to share this scope with.
              </Form.Text>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer className="d-flex justify-content-between">
          <Button 
            variant="outline-danger" 
            onClick={() => handleDeleteScope(editScope.id)}
            disabled={isUpdatingScope || isDeletingScope}
          >
            {isDeletingScope ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                Deleting...
              </>
            ) : (
              <>
                <i className="bi bi-trash me-1"></i>
                Delete Scope
              </>
            )}
          </Button>
          <div className="d-flex gap-2">
            <Button 
              variant="outline-secondary" 
              onClick={() => setShowEditScopeModal(false)}
              disabled={isUpdatingScope || isDeletingScope}
            >
              Cancel
            </Button>
            <Button 
              variant="primary" 
              onClick={handleUpdateScope}
              disabled={!editScope.name.trim() || isUpdatingScope || isDeletingScope}
            >
              {isUpdatingScope ? (
                <>
                  <span className="spinner-border spinner-border-sm me-2" role="status" aria-hidden="true"></span>
                  Saving...
                </>
              ) : (
                'Save Changes'
              )}
            </Button>
          </div>
        </Modal.Footer>
      </Modal>
    </div>
  );
};

export default SpheresPage;
