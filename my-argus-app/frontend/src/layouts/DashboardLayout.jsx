import React, { useState, useEffect, useRef, useCallback } from 'react';
import { Outlet, Link, useLocation, useNavigate } from 'react-router-dom';
import { Modal, Form, Button, Dropdown } from 'react-bootstrap';
import { sphereApiService, scopeApiService } from '@/services/sphereApiService';
import { countsApi } from '@/services/api';
import { zettelService } from '@/services/storage';
import TileLoader from '@/components/ui/TileLoader';
import { useSession } from '@/context/SessionContext';
import { useAuth } from '@/context/AuthContext';
import ArgusIcon from '@/components/ArgusIcon';
import ArgusSessionModal from '@/components/ArgusSessionModal';

// Colors for sphere/scope editing
const SIDEBAR_COLORS = [
  { value: '#6366f1', name: 'Indigo' },
  { value: '#8b5cf6', name: 'Purple' },
  { value: '#ec4899', name: 'Pink' },
  { value: '#ef4444', name: 'Red' },
  { value: '#f97316', name: 'Orange' },
  { value: '#f59e0b', name: 'Amber' },
  { value: '#10b981', name: 'Green' },
  { value: '#14b8a6', name: 'Teal' },
  { value: '#06b6d4', name: 'Cyan' },
  { value: '#3b82f6', name: 'Blue' },
  { value: '#6b7280', name: 'Gray' },
];

// Common icons for spheres
const SIDEBAR_ICONS = [
  { icon: 'bi-briefcase', label: 'Work' },
  { icon: 'bi-building', label: 'Building' },
  { icon: 'bi-laptop', label: 'Laptop' },
  { icon: 'bi-code-slash', label: 'Code' },
  { icon: 'bi-graph-up', label: 'Growth' },
  { icon: 'bi-house', label: 'Home' },
  { icon: 'bi-heart-pulse', label: 'Health' },
  { icon: 'bi-activity', label: 'Fitness' },
  { icon: 'bi-people', label: 'Family' },
  { icon: 'bi-person-heart', label: 'Relationships' },
  { icon: 'bi-wallet2', label: 'Finance' },
  { icon: 'bi-piggy-bank', label: 'Savings' },
  { icon: 'bi-mortarboard', label: 'Education' },
  { icon: 'bi-book', label: 'Learning' },
  { icon: 'bi-airplane', label: 'Travel' },
  { icon: 'bi-camera', label: 'Hobbies' },
  { icon: 'bi-music-note', label: 'Music' },
  { icon: 'bi-star', label: 'Goals' },
];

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
const DashboardLayout = ({ user: propUser }) => {
  const location = useLocation();
  const navigate = useNavigate();
  
  // Auth context (takes precedence over prop)
  const { user: authUser, isAuthenticated, login, logout } = useAuth();
  const user = authUser || propUser;
  
  // Session tracking
  const { sessionSummary, optimizationQueueCount } = useSession();
  const [showArgusModal, setShowArgusModal] = useState(false);
  
  // Data
  const [spheres, setSpheres] = useState([]);
  const [scopes, setScopes] = useState([]);
  const [entityCounts, setEntityCounts] = useState({ byScope: {}, bySphere: {}, unclassified: { emails: 0, tasks: 0 }, total: { emails: 0, tasks: 0 }, unreadEmails: 0, openTasks: 0 });
  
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
  
  // Edit scope modal
  const [showEditScopeModal, setShowEditScopeModal] = useState(false);
  const [editScopeData, setEditScopeData] = useState({ id: null, name: '', description: '', color: '' });
  const [isSavingScope, setIsSavingScope] = useState(false);
  
  // Edit sphere modal
  const [showEditSphereModal, setShowEditSphereModal] = useState(false);
  const [editSphereData, setEditSphereData] = useState({ id: null, name: '', description: '', color: '', icon: '' });
  const [isSavingSphere, setIsSavingSphere] = useState(false);
  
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
      // Fetch spheres, scopes, and counts from API
      const [sphereData, scopeData, countsData] = await Promise.all([
        sphereApiService.getAll(),
        scopeApiService.getAll(),
        countsApi.getAll().catch(() => ({ byScope: {}, bySphere: {}, unclassified: { emails: 0, tasks: 0 }, total: { emails: 0, tasks: 0 } })),
      ]);
      
      setSpheres(sphereData);
      setScopes(scopeData);
      setEntityCounts(countsData);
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
    const scope = scopes.find(s => s.id === scopeId);
    if (scope) {
      setEditScopeData({
        id: scope.id,
        name: scope.name || '',
        description: scope.description || '',
        color: scope.color || '',
      });
      setShowEditScopeModal(true);
    }
  };

  const handleSaveScope = async () => {
    if (!editScopeData.name.trim() || isSavingScope) return;
    
    setIsSavingScope(true);
    try {
      await scopeApiService.update(editScopeData.id, {
        name: editScopeData.name.trim(),
        description: editScopeData.description,
        color: editScopeData.color,  // Send empty string to clear, or color value
      });
      setShowEditScopeModal(false);
      loadData(); // Refresh data
    } catch (error) {
      console.error('Failed to update scope:', error);
      alert('Failed to update scope. Please try again.');
    } finally {
      setIsSavingScope(false);
    }
  };

  const handleDeleteScope = async (scopeId) => {
    if (!window.confirm('Delete this scope?')) return;
    
    try {
      await scopeApiService.delete(scopeId, true);
      setShowEditScopeModal(false);
      setMenuOpenScopeId(null);
      loadData();
    } catch (error) {
      console.error('Failed to delete scope:', error);
      alert('Failed to delete scope. Please try again.');
    }
  };

  // Edit sphere handlers
  const handleEditSphere = (sphereId) => {
    const sphere = spheres.find(s => s.id === sphereId);
    if (sphere) {
      setEditSphereData({
        id: sphere.id,
        name: sphere.name || '',
        description: sphere.description || '',
        color: sphere.color || '#6366f1',
        icon: sphere.icon || 'bi-briefcase',
      });
      setShowEditSphereModal(true);
    }
  };

  const handleSaveSphere = async () => {
    if (!editSphereData.name.trim() || isSavingSphere) return;
    
    setIsSavingSphere(true);
    try {
      await sphereApiService.update(editSphereData.id, {
        name: editSphereData.name.trim(),
        description: editSphereData.description,
        color: editSphereData.color,
        icon: editSphereData.icon,
      });
      setShowEditSphereModal(false);
      loadData();
    } catch (error) {
      console.error('Failed to update sphere:', error);
      alert('Failed to update sphere. Please try again.');
    } finally {
      setIsSavingSphere(false);
    }
  };

  const handleDeleteSphere = async (sphereId) => {
    if (!window.confirm('Delete this sphere and all its scopes?')) return;
    
    try {
      await sphereApiService.delete(sphereId, true);
      setShowEditSphereModal(false);
      loadData();
    } catch (error) {
      console.error('Failed to delete sphere:', error);
      alert('Failed to delete sphere. Please try again.');
    }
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

  // Function to refresh just the counts (without reloading all data)
  const refreshCounts = useCallback(async () => {
    try {
      const countsData = await countsApi.getAll();
      setEntityCounts(countsData);
    } catch (err) {
      console.error('Failed to refresh counts:', err);
    }
  }, []);

  // Context passed to child pages
  const contextValue = { 
    spheres,
    scopes,
    loading,  // Pass loading state to child pages
    apiError,
    activeScopeFilter,
    setActiveScopeFilter,
    refreshData: loadData,
    refreshCounts,  // Lightweight refresh for counts only
    entityCounts,   // Pass counts to child pages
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
            {entityCounts.openTasks > 0 && (
              <span className="topbar-badge tasks">{entityCounts.openTasks}</span>
            )}
          </Link>
          <Link to="/messages" className={`topbar-link ${currentModule === 'messages' ? 'active' : ''}`}>
            <i className="bi bi-chat-dots"></i>
            <span>Messages</span>
            {entityCounts.unreadEmails > 0 && (
              <span className="topbar-badge messages">{entityCounts.unreadEmails}</span>
            )}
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
          
          {/* User menu */}
          {isAuthenticated ? (
            <Dropdown align="end">
              <Dropdown.Toggle as="div" className="topbar-user-dropdown" style={{ cursor: 'pointer' }}>
                <div className="user-avatar">
                  {user?.picture ? (
                    <img src={user.picture} alt={user.name} className="user-avatar-img" />
                  ) : (
                    <i className="bi bi-person-fill"></i>
                  )}
                </div>
                <span className="user-name">{user?.name || user?.email?.split('@')[0] || 'User'}</span>
              </Dropdown.Toggle>
              <Dropdown.Menu>
                <Dropdown.Header>
                  <div className="text-muted small">{user?.email}</div>
                </Dropdown.Header>
                <Dropdown.Divider />
                <Dropdown.Item onClick={() => navigate('/settings')}>
                  <i className="bi bi-gear me-2"></i>Settings
                </Dropdown.Item>
                <Dropdown.Item onClick={() => navigate('/accounts')}>
                  <i className="bi bi-envelope me-2"></i>Connected Accounts
                </Dropdown.Item>
                <Dropdown.Divider />
                <Dropdown.Item onClick={logout} className="text-danger">
                  <i className="bi bi-box-arrow-right me-2"></i>Sign Out
                </Dropdown.Item>
              </Dropdown.Menu>
            </Dropdown>
          ) : (
            <button className="google-signin-btn-header" onClick={login} title="Sign in with Google">
              <svg className="google-icon" viewBox="0 0 24 24" width="16" height="16">
                <path fill="#4285F4" d="M22.56 12.25c0-.78-.07-1.53-.2-2.25H12v4.26h5.92c-.26 1.37-1.04 2.53-2.21 3.31v2.77h3.57c2.08-1.92 3.28-4.74 3.28-8.09z"/>
                <path fill="#34A853" d="M12 23c2.97 0 5.46-.98 7.28-2.66l-3.57-2.77c-.98.66-2.23 1.06-3.71 1.06-2.86 0-5.29-1.93-6.16-4.53H2.18v2.84C3.99 20.53 7.7 23 12 23z"/>
                <path fill="#FBBC05" d="M5.84 14.09c-.22-.66-.35-1.36-.35-2.09s.13-1.43.35-2.09V7.07H2.18C1.43 8.55 1 10.22 1 12s.43 3.45 1.18 4.93l2.85-2.22.81-.62z"/>
                <path fill="#EA4335" d="M12 5.38c1.62 0 3.06.56 4.21 1.64l3.15-3.15C17.45 2.09 14.97 1 12 1 7.7 1 3.99 3.47 2.18 7.07l3.66 2.84c.87-2.6 3.3-4.53 6.16-4.53z"/>
              </svg>
              <span>Sign in</span>
            </button>
          )}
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
                  <>
                    {spheres.map(sphere => {
                      const sphereScopes = getScopesForSphere(sphere.id);
                      const isExpanded = expandedSpheres[sphere.id];
                      const sphereCounts = entityCounts.bySphere[sphere.id] || { emails: 0, tasks: 0 };
                      const hasCounts = sphereCounts.emails > 0 || sphereCounts.tasks > 0;
                    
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
                              {hasCounts && (
                                <span className="entity-counts">
                                  {sphereCounts.emails > 0 && (
                                    <span className="count-badge emails" title="Emails">
                                      <i className="bi bi-envelope"></i> {sphereCounts.emails}
                                    </span>
                                  )}
                                  {sphereCounts.tasks > 0 && (
                                    <span className="count-badge tasks" title="Tasks">
                                      <i className="bi bi-check-square"></i> {sphereCounts.tasks}
                                    </span>
                                  )}
                                </span>
                              )}
                            </button>
                            <div className="sphere-actions">
                              <button
                                className="sphere-action-btn"
                                onClick={(e) => { e.stopPropagation(); handleEditSphere(sphere.id); }}
                                title={`Edit ${sphere.name}`}
                              >
                                <i className="bi bi-pencil"></i>
                              </button>
                              <button
                                className="sphere-action-btn sphere-add-btn"
                                onClick={(e) => handleOpenQuickScopeModal(sphere.id, e)}
                                title={`Add scope to ${sphere.name}`}
                              >
                                <i className="bi bi-plus"></i>
                              </button>
                            </div>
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
                                const scopeCounts = entityCounts.byScope[scope.id] || { emails: 0, tasks: 0 };
                                const hasScopeCounts = scopeCounts.emails > 0 || scopeCounts.tasks > 0;
                                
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
                                      {hasScopeCounts && (
                                        <span className="entity-counts scope-counts">
                                          {scopeCounts.emails > 0 && (
                                            <span className="count-badge emails small" title="Emails">
                                              <i className="bi bi-envelope"></i> {scopeCounts.emails}
                                            </span>
                                          )}
                                          {scopeCounts.tasks > 0 && (
                                            <span className="count-badge tasks small" title="Tasks">
                                              <i className="bi bi-check-square"></i> {scopeCounts.tasks}
                                            </span>
                                          )}
                                        </span>
                                      )}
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
                    })}
                  </>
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
                value={editScopeData.name}
                onChange={(e) => setEditScopeData({ ...editScopeData, name: e.target.value })}
                autoFocus
              />
            </Form.Group>
            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this scope about?"
                value={editScopeData.description}
                onChange={(e) => setEditScopeData({ ...editScopeData, description: e.target.value })}
              />
            </Form.Group>
            <Form.Group className="mb-3">
              <Form.Label>Color (optional)</Form.Label>
              <div className="color-picker">
                <button
                  type="button"
                  className={`color-option ${!editScopeData.color ? 'selected' : ''}`}
                  style={{ 
                    backgroundColor: scopes.find(s => s.id === editScopeData.id)?.sphereColor || '#6366f1',
                    opacity: !editScopeData.color ? 1 : 0.5,
                  }}
                  onClick={() => setEditScopeData({ ...editScopeData, color: '' })}
                  title="Inherit from sphere"
                />
                {SIDEBAR_COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${editScopeData.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setEditScopeData({ ...editScopeData, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer className="d-flex justify-content-between">
          <Button 
            variant="outline-danger" 
            onClick={() => handleDeleteScope(editScopeData.id)}
            disabled={isSavingScope}
          >
            <i className="bi bi-trash me-1"></i>
            Delete
          </Button>
          <div>
            <Button 
              variant="outline-secondary" 
              onClick={() => setShowEditScopeModal(false)} 
              disabled={isSavingScope}
              className="me-2"
            >
              Cancel
            </Button>
            <Button 
              variant="primary" 
              onClick={handleSaveScope}
              disabled={!editScopeData.name.trim() || isSavingScope}
            >
              {isSavingScope ? 'Saving...' : 'Save Changes'}
            </Button>
          </div>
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
                value={editSphereData.name}
                onChange={(e) => setEditSphereData({ ...editSphereData, name: e.target.value })}
                autoFocus
              />
            </Form.Group>
            <Form.Group className="mb-3">
              <Form.Label>Description</Form.Label>
              <Form.Control
                as="textarea"
                rows={2}
                placeholder="What is this life domain about?"
                value={editSphereData.description}
                onChange={(e) => setEditSphereData({ ...editSphereData, description: e.target.value })}
              />
            </Form.Group>
            <Form.Group className="mb-3">
              <Form.Label>Color</Form.Label>
              <div className="color-picker">
                {SIDEBAR_COLORS.map(color => (
                  <button
                    key={color.value}
                    type="button"
                    className={`color-option ${editSphereData.color === color.value ? 'selected' : ''}`}
                    style={{ backgroundColor: color.value }}
                    onClick={() => setEditSphereData({ ...editSphereData, color: color.value })}
                    title={color.name}
                  />
                ))}
              </div>
            </Form.Group>
            <Form.Group className="mb-3">
              <Form.Label>Icon</Form.Label>
              <div className="icon-picker-grid">
                {SIDEBAR_ICONS.map(({ icon, label }) => (
                  <button
                    key={icon}
                    type="button"
                    className={`icon-option ${editSphereData.icon === icon ? 'selected' : ''}`}
                    onClick={() => setEditSphereData({ ...editSphereData, icon })}
                    style={{ 
                      color: editSphereData.icon === icon ? editSphereData.color : undefined,
                      borderColor: editSphereData.icon === icon ? editSphereData.color : undefined,
                    }}
                    title={label}
                  >
                    <i className={icon}></i>
                  </button>
                ))}
              </div>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer className="d-flex justify-content-between">
          <Button 
            variant="outline-danger" 
            onClick={() => handleDeleteSphere(editSphereData.id)}
            disabled={isSavingSphere}
          >
            <i className="bi bi-trash me-1"></i>
            Delete
          </Button>
          <div>
            <Button 
              variant="outline-secondary" 
              onClick={() => setShowEditSphereModal(false)} 
              disabled={isSavingSphere}
              className="me-2"
            >
              Cancel
            </Button>
            <Button 
              variant="primary" 
              onClick={handleSaveSphere}
              disabled={!editSphereData.name.trim() || isSavingSphere}
            >
              {isSavingSphere ? 'Saving...' : 'Save Changes'}
            </Button>
          </div>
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
