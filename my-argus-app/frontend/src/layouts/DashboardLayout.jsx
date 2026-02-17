import React, { useState, useEffect, useRef, useCallback } from 'react';
import { Outlet, Link, useLocation, useNavigate } from 'react-router-dom';
import { Modal, Form, Button } from 'react-bootstrap';
import { sphereApiService, scopeApiService } from '@/services/sphereApiService';
import { zettelService } from '@/services/storage';
import TileLoader from '@/components/ui/TileLoader';
import { useSession } from '@/context/SessionContext';
import ArgusIcon from '@/components/ArgusIcon';
import ArgusSessionModal from '@/components/ArgusSessionModal';

/**
 * DashboardLayout
 * 
 * Main shell layout with:
 * - Top navbar: Module navigation
 * - Left sidebar: Collapsible Sphere/Scope hierarchy
 * - Main content area
 * 
 * NAMESPACE:
 * - Spheres: Permanent life domains (Work, Health, Family, Home)
 * - Scopes: Specific focuses/projects within spheres (can be closed)
 */
const DashboardLayout = ({ user }) => {
  const location = useLocation();
  const navigate = useNavigate();
  
  // Session tracking
  const { sessionSummary, optimizationQueueCount } = useSession();
  const [showArgusModal, setShowArgusModal] = useState(false);
  
  // Data
  const [spheres, setSpheres] = useState([]);
  const [scopes, setScopes] = useState([]);
  
  // UI state
  const [sidebarWidth, setSidebarWidth] = useState(220);
  const [isResizing, setIsResizing] = useState(false);
  const [expandedSpheres, setExpandedSpheres] = useState({}); // { sphereId: true/false }
  const [activeScopeFilter, setActiveScopeFilter] = useState(null);
  
  // Scope menu state
  const [menuOpenScopeId, setMenuOpenScopeId] = useState(null);
  const menuRef = useRef(null);
  const sidebarRef = useRef(null);
  
  // Sidebar resize constants
  const MIN_SIDEBAR_WIDTH = 160;
  const MAX_SIDEBAR_WIDTH = 400;
  
  // Quick add scope modal
  const [showQuickScopeModal, setShowQuickScopeModal] = useState(false);
  const [quickScopeSphereId, setQuickScopeSphereId] = useState(null);
  const [quickScopeName, setQuickScopeName] = useState('');
  
  // For Notes module
  const [noteSearchQuery, setNoteSearchQuery] = useState('');
  const [allTags, setAllTags] = useState([]);
  const [selectedTag, setSelectedTag] = useState(null);

  // Loading state for API
  const [loading, setLoading] = useState(true);
  const [apiError, setApiError] = useState(null);

  // Load data from API
  const loadData = useCallback(async () => {
    setLoading(true);
    setApiError(null);
    try {
      // Fetch spheres and scopes from Databricks API
      const [sphereData, scopeData] = await Promise.all([
        sphereApiService.getAll(),
        scopeApiService.getAll(),
      ]);
      
      setSpheres(sphereData);
      setScopes(scopeData);
      loadTags(); // Tags still from localStorage for now
      
      // Expand all spheres by default
      const expanded = {};
      sphereData.forEach(s => { expanded[s.id] = true; });
      setExpandedSpheres(expanded);
    } catch (err) {
      console.error('Failed to load spheres/scopes from API:', err);
      setApiError('Failed to load data from backend');
    } finally {
      setLoading(false);
    }
  }, []);

  // Load data on mount
  useEffect(() => {
    loadData();
  }, [loadData]);

  // Close menu when clicking outside
  useEffect(() => {
    const handleClickOutside = (e) => {
      if (menuRef.current && !menuRef.current.contains(e.target)) {
        setMenuOpenScopeId(null);
      }
    };
    document.addEventListener('mousedown', handleClickOutside);
    return () => document.removeEventListener('mousedown', handleClickOutside);
  }, []);

  // Sidebar resize handlers
  useEffect(() => {
    const handleMouseMove = (e) => {
      if (!isResizing) return;
      const newWidth = e.clientX;
      if (newWidth >= MIN_SIDEBAR_WIDTH && newWidth <= MAX_SIDEBAR_WIDTH) {
        setSidebarWidth(newWidth);
      }
    };

    const handleMouseUp = () => {
      setIsResizing(false);
      document.body.style.cursor = '';
      document.body.style.userSelect = '';
    };

    if (isResizing) {
      document.body.style.cursor = 'col-resize';
      document.body.style.userSelect = 'none';
      document.addEventListener('mousemove', handleMouseMove);
      document.addEventListener('mouseup', handleMouseUp);
    }

    return () => {
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
    };
  }, [isResizing]);

  const handleResizeStart = (e) => {
    e.preventDefault();
    setIsResizing(true);
  };

  const loadTags = () => {
    const zettel = zettelService.getAll();
    const tags = new Set();
    zettel.forEach(z => {
      if (z.tags) z.tags.forEach(t => tags.add(t));
    });
    setAllTags(Array.from(tags).sort());
  };

  // Toggle sphere expansion
  const toggleSphereExpand = (sphereId) => {
    setExpandedSpheres(prev => ({
      ...prev,
      [sphereId]: !prev[sphereId]
    }));
  };

  // Handle scope click - navigate in Spheres module, filter in other modules
  const handleScopeClick = (scopeId) => {
    if (currentModule === 'spheres') {
      // In Spheres module, clicking a scope navigates to its detail page
      navigate(`/scopes/${scopeId}`);
    } else {
      // In other modules, clicking a scope toggles the filter
      setActiveScopeFilter(prev => prev === scopeId ? null : scopeId);
    }
  };

  // 3-dot menu actions
  const handleGoToScope = (scopeId) => {
    setMenuOpenScopeId(null);
    navigate(`/scopes/${scopeId}`);
  };

  const handleShareScope = (scopeId) => {
    setMenuOpenScopeId(null);
    alert('Share functionality coming soon!');
  };

  const handleEditScope = (scopeId) => {
    setMenuOpenScopeId(null);
    navigate(`/scopes/${scopeId}?edit=true`);
  };

  // Quick add scope from sidebar
  const handleOpenQuickScopeModal = (sphereId, e) => {
    e.stopPropagation();
    setQuickScopeSphereId(sphereId);
    setQuickScopeName('');
    setShowQuickScopeModal(true);
  };

  const [isCreatingScope, setIsCreatingScope] = useState(false);

  const handleQuickCreateScope = async () => {
    if (!quickScopeName.trim() || !quickScopeSphereId || isCreatingScope) return;
    
    setIsCreatingScope(true);
    try {
      await scopeApiService.create({
        sphereId: quickScopeSphereId,
        name: quickScopeName.trim(),
        description: '',
        color: null,
      });
      
      setShowQuickScopeModal(false);
      setQuickScopeName('');
      setQuickScopeSphereId(null);
      loadData(); // Refresh to show new scope
    } catch (error) {
      console.error('Failed to create scope:', error);
      alert('Failed to create scope. Please try again.');
    } finally {
      setIsCreatingScope(false);
    }
  };

  // Determine current module
  const getCurrentModule = () => {
    if (location.pathname === '/') return 'home';
    if (location.pathname.startsWith('/spheres')) return 'spheres';
    if (location.pathname.startsWith('/scopes')) return 'spheres';
    if (location.pathname.startsWith('/calendar')) return 'calendar';
    if (location.pathname.startsWith('/zettelkasten')) return 'notes';
    if (location.pathname.startsWith('/tasks')) return 'tasks';
    if (location.pathname.startsWith('/messages')) return 'messages';
    if (location.pathname.startsWith('/context')) return 'context';
    if (location.pathname.startsWith('/decisions')) return 'decisions';
    if (location.pathname.startsWith('/logs')) return 'logs';
    return 'home';
  };

  const currentModule = getCurrentModule();

  // Get the currently viewed scope ID from URL (when on scope detail page)
  const getViewedScopeId = () => {
    const match = location.pathname.match(/^\/scopes\/([^/]+)/);
    return match ? match[1] : null;
  };
  const viewedScopeId = getViewedScopeId();

  // Get scopes for a sphere (API already filters archived scopes)
  const getScopesForSphere = (sphereId) => {
    return scopes.filter(s => s.sphereId === sphereId);
  };

  // Get effective color for a scope
  const getScopeColor = (scope) => {
    // Use scope's own color if set
    if (scope.color) return scope.color;
    // API includes sphereColor directly on scope
    if (scope.sphereColor) return scope.sphereColor;
    // Fallback: find sphere and use its color
    const sphere = spheres.find(s => s.id === scope.sphereId);
    return sphere?.color || '#6366f1';
  };

  // Context passed to child pages
  const contextValue = { 
    spheres,
    scopes,
    loading,  // Pass loading state to child pages
    apiError,
    activeScopeFilter,
    setActiveScopeFilter,
    refreshData: loadData,
    getScopeColor,
    noteSearchQuery,
    setNoteSearchQuery,
    selectedTag,
    setSelectedTag,
    allTags,
    refreshTags: loadTags,
    // Argus session modal
    openArgusModal: () => setShowArgusModal(true),
  };

  return (
    <div className="app-layout">
      {/* Top Navigation */}
      <header className="app-topbar">
        <Link to="/" className="topbar-brand">
          <i className="bi bi-eye-fill"></i>
          <span>MY-ARGUS</span>
        </Link>

        <nav className="topbar-nav">
          <Link to="/" className={`topbar-link ${currentModule === 'home' ? 'active' : ''}`}>
            <i className="bi bi-house"></i>
            <span>Home</span>
          </Link>
          <Link to="/spheres" className={`topbar-link ${currentModule === 'spheres' ? 'active' : ''}`}>
            <i className="bi bi-diagram-3"></i>
            <span>Spheres</span>
          </Link>
          <Link to="/calendar" className={`topbar-link ${currentModule === 'calendar' ? 'active' : ''}`}>
            <i className="bi bi-calendar3"></i>
            <span>Calendar</span>
          </Link>
          <Link to="/zettelkasten" className={`topbar-link ${currentModule === 'notes' ? 'active' : ''}`}>
            <i className="bi bi-journal-text"></i>
            <span>Notes</span>
          </Link>
          <Link to="/tasks" className={`topbar-link ${currentModule === 'tasks' ? 'active' : ''}`}>
            <i className="bi bi-check2-square"></i>
            <span>Tasks</span>
          </Link>
          <Link to="/messages" className={`topbar-link ${currentModule === 'messages' ? 'active' : ''}`}>
            <i className="bi bi-chat-dots"></i>
            <span>Messages</span>
          </Link>
          <Link to="/context" className={`topbar-link ${currentModule === 'context' ? 'active' : ''}`}>
            <i className="bi bi-compass"></i>
            <span>Context</span>
          </Link>
          <Link to="/decisions" className={`topbar-link ${currentModule === 'decisions' ? 'active' : ''}`}>
            <i className="bi bi-signpost-split"></i>
            <span>Decisions</span>
          </Link>
          <Link to="/logs" className={`topbar-link ${currentModule === 'logs' ? 'active' : ''}`}>
            <i className="bi bi-journal-code"></i>
            <span>Logs</span>
          </Link>
        </nav>

        <div className="topbar-actions">
          {/* Argus Session Indicator - Always visible, clickable to open session modal */}
          <button 
            className={`topbar-session-indicator ${sessionSummary.changeCount > 0 || optimizationQueueCount > 0 ? 'has-activity' : 'idle'}`}
            onClick={() => setShowArgusModal(true)}
            title={sessionSummary.changeCount > 0 || optimizationQueueCount > 0
              ? `Session active: ${sessionSummary.changeCount} changes, ${optimizationQueueCount} to optimize. Click to view.`
              : 'Click to view Argus session'
            }
          >
            <ArgusIcon 
              size={18} 
              variant={optimizationQueueCount > 0 ? 'running' : (sessionSummary.changeCount > 0 ? 'active' : 'inactive')} 
            />
            {(sessionSummary.changeCount > 0 || optimizationQueueCount > 0) && (
              <span className="session-indicator-count">
                {optimizationQueueCount > 0 ? optimizationQueueCount : sessionSummary.changeCount}
              </span>
            )}
          </button>
          
          <button className="topbar-btn" title="Search">
            <i className="bi bi-search"></i>
          </button>
          <button className="topbar-btn" title="Notifications">
            <i className="bi bi-bell"></i>
          </button>
          <div className="topbar-user">
            <div className="user-avatar">
              <i className="bi bi-person-fill"></i>
            </div>
            <span className="user-name">{user?.email?.split('@')[0] || 'User'}</span>
          </div>
        </div>
      </header>

      <div className="app-body">
        {/* Left Sidebar */}
        <aside 
          ref={sidebarRef}
          className="app-sidebar"
          style={{ width: sidebarWidth }}
        >
          <div className="sidebar-content">
            {/* Spheres & Scopes hierarchy */}
            <div className="sidebar-section sidebar-spheres">
              <div className="sidebar-section-header">
                <span className="sidebar-section-title">Spheres & Scopes</span>
                <Link to="/spheres" className="sidebar-action" title="Manage spheres">
                  <i className="bi bi-gear"></i>
                </Link>
              </div>
              
              <nav className="sphere-nav" ref={menuRef}>
                {loading ? (
                  <TileLoader text="Loading spheres..." size="sm" />
                ) : apiError ? (
                  <div className="sphere-nav-empty">
                    <p style={{ color: '#ef4444' }}>{apiError}</p>
                    <button className="btn btn-sm btn-outline-primary" onClick={loadData}>
                      Retry
                    </button>
                  </div>
                ) : spheres.length === 0 ? (
                  <div className="sphere-nav-empty">
                    <p>No spheres in database</p>
                    <small className="text-muted">Run the Databricks notebooks to add spheres</small>
                  </div>
                ) : (
                  spheres.map(sphere => {
                    const sphereScopes = getScopesForSphere(sphere.id);
                    const isExpanded = expandedSpheres[sphere.id];
                    
                    return (
                      <div key={sphere.id} className="sphere-group">
                        {/* Sphere header */}
                        <div className="sphere-header-wrapper">
                          <button
                            className="sphere-header"
                            onClick={() => toggleSphereExpand(sphere.id)}
                            style={{ '--sphere-color': sphere.color }}
                          >
                            <i className={`bi bi-chevron-${isExpanded ? 'down' : 'right'} sphere-chevron`}></i>
                            <i className={`${sphere.icon} sphere-icon`}></i>
                            <span className="sphere-name">{sphere.name}</span>
                          </button>
                          <button
                            className="sphere-add-btn"
                            onClick={(e) => handleOpenQuickScopeModal(sphere.id, e)}
                            title={`Add scope to ${sphere.name}`}
                          >
                            <i className="bi bi-plus"></i>
                          </button>
                        </div>
                        
                        {/* Scopes under this sphere */}
                        {isExpanded && (
                          <div className="scope-list">
                            {sphereScopes.length === 0 ? (
                              <div className="scope-empty">No active scopes</div>
                            ) : (
                              sphereScopes.map(scope => {
                                // Active if filtering OR viewing this scope's detail page
                                const isActive = activeScopeFilter === scope.id || viewedScopeId === scope.id;
                                const isShared = scope.sharedWith && scope.sharedWith.length > 0;
                                const scopeColor = getScopeColor(scope);
                                
                                return (
                                  <div 
                                    key={scope.id} 
                                    className={`scope-nav-row ${isActive ? 'active' : ''}`}
                                    style={{ '--scope-color': scopeColor }}
                                  >
                                    {/* Clickable area - navigates in Spheres, filters in other modules */}
                                    <button
                                      className="scope-nav-item"
                                      onClick={() => handleScopeClick(scope.id)}
                                      title={currentModule === 'spheres' ? `Open ${scope.name}` : `Filter by ${scope.name}`}
                                    >
                                      <span className="scope-nav-dot"></span>
                                      <span className="scope-nav-name">{scope.name}</span>
                                    </button>
                                    
                                    {/* Icons: filter, shared, three-dots, open-scope */}
                                    <div className="scope-nav-icons">
                                      {activeScopeFilter === scope.id && (
                                        <i className="bi bi-funnel-fill scope-icon-filter" title="Filtering"></i>
                                      )}
                                      {isShared && (
                                        <i className="bi bi-people-fill scope-icon-shared" title="Shared"></i>
                                      )}
                                      
                                      {/* Hover-only actions */}
                                      <div className="scope-nav-menu-wrapper">
                                        <button
                                          className="scope-nav-action-btn"
                                          onClick={(e) => {
                                            e.stopPropagation();
                                            setMenuOpenScopeId(menuOpenScopeId === scope.id ? null : scope.id);
                                          }}
                                          title="More options"
                                        >
                                          <i className="bi bi-three-dots"></i>
                                        </button>
                                        
                                        {menuOpenScopeId === scope.id && (
                                          <div className="scope-nav-dropdown">
                                            <button onClick={() => handleEditScope(scope.id)}>
                                              <i className="bi bi-pencil"></i>
                                              Edit scope
                                            </button>
                                            <button onClick={() => handleShareScope(scope.id)}>
                                              <i className="bi bi-share"></i>
                                              Share scope
                                            </button>
                                          </div>
                                        )}
                                      </div>
                                      
                                      <button
                                        className="scope-nav-action-btn"
                                        onClick={(e) => {
                                          e.stopPropagation();
                                          handleGoToScope(scope.id);
                                        }}
                                        title="Open scope"
                                      >
                                        <i className="bi bi-box-arrow-up-right"></i>
                                      </button>
                                    </div>
                                  </div>
                                );
                              })
                            )}
                          </div>
                        )}
                      </div>
                    );
                  })
                )}
              </nav>
            </div>
          </div>

          {/* Resize handle */}
          <div 
            className="sidebar-resize-handle"
            onMouseDown={handleResizeStart}
          />
        </aside>

        {/* Main Content */}
        <main className="app-content">
          <Outlet context={contextValue} />
        </main>
      </div>

      {/* Quick Add Scope Modal */}
      <Modal show={showQuickScopeModal} onHide={() => setShowQuickScopeModal(false)} centered size="sm">
        <Modal.Header closeButton>
          <Modal.Title style={{ fontSize: '1rem' }}>
            Add Scope to {spheres.find(s => s.id === quickScopeSphereId)?.name}
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form onSubmit={(e) => { e.preventDefault(); handleQuickCreateScope(); }}>
            <Form.Control
              type="text"
              placeholder="Scope name..."
              value={quickScopeName}
              onChange={(e) => setQuickScopeName(e.target.value)}
              autoFocus
            />
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="outline-secondary" size="sm" onClick={() => setShowQuickScopeModal(false)} disabled={isCreatingScope}>
            Cancel
          </Button>
          <Button 
            variant="primary" 
            size="sm"
            onClick={handleQuickCreateScope}
            disabled={!quickScopeName.trim() || isCreatingScope}
          >
            {isCreatingScope ? (
              <>
                <span className="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>
                Adding...
              </>
            ) : (
              'Add Scope'
            )}
          </Button>
        </Modal.Footer>
      </Modal>
      
      {/* Argus Session Modal - fetches data itself when opened */}
      <ArgusSessionModal
        show={showArgusModal}
        onHide={() => setShowArgusModal(false)}
        scopes={scopes}
        spheres={spheres}
      />
    </div>
  );
};

export default DashboardLayout;
