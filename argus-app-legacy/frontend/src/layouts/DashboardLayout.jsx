import React, { useState } from 'react';
import { Outlet, Link, useLocation } from 'react-router-dom';
import { 
  DemoProvider, 
  useDemo, 
  DemoControls, 
  DemoOverlay, 
  DemoManagerModal, 
  loadDemo,
  DemoBuilderProvider,
  useDemoBuilder,
  FloatingBuilderPanel,
  DemoBuilderOverlay
} from '@/modules/mechanics/demo';

// Inner layout component that uses Demo context
const DashboardLayoutInner = ({ user }) => {
  const location = useLocation();
  const [isEditMode, setIsEditMode] = useState(false);
  const [showAddTileModal, setShowAddTileModal] = useState(false);
  
  // Demo state
  const { isPlaying, startDemo } = useDemo();
  const { isBuilding, startBuilder, loadDemoForEditing, showFloatingPanel, toggleFloatingPanel } = useDemoBuilder();
  const [showDemoManager, setShowDemoManager] = useState(false);
  
  // Builder mode acts like edit mode for tiles (so they're movable/customizable)
  const effectiveEditMode = isEditMode || isBuilding;
  
  const contextValue = { 
    isEditMode: effectiveEditMode, 
    showAddTileModal, 
    setShowAddTileModal 
  };

  // Get module from current route
  const currentModule = location.pathname === '/em-analytics' ? 'em-analytics' 
    : location.pathname === '/quality-report' ? 'quality-report'
    : location.pathname === '/feedback-loop' ? 'feedback-loop'
    : location.pathname === '/customer-validation' ? 'customer-validation'
    : null;

  // Get assigned demo for current module (from localStorage with defaults)
  const getAssignedDemo = () => {
    if (!currentModule) return null;
    
    // Default demos per module
    const DEFAULT_DEMOS = {
      'em-analytics': 'em-analytics-intro',
      'quality-report': null,
      'feedback-loop': null,
      'customer-validation': null,
    };
    
    try {
      const stored = localStorage.getItem(`demo-assigned-${currentModule}`);
      return stored || DEFAULT_DEMOS[currentModule];
    } catch {
      return DEFAULT_DEMOS[currentModule];
    }
  };

  const assignedDemoId = getAssignedDemo();
  const hasAssignedDemo = !!assignedDemoId;

  // Handle demo play click (left side of split button)
  const handleDemoPlay = () => {
    if (!assignedDemoId) return;
    const demo = loadDemo(assignedDemoId);
    if (demo) {
      startDemo(demo);
    }
  };

  // Handle demo manager click (right side - three dots)
  const handleDemoManager = () => {
    setShowDemoManager(true);
  };

  // Handle create demo (launch builder)
  const handleCreateDemo = () => {
    if (!currentModule) {
      alert('Please navigate to a module page to create a demo');
      return;
    }
    startBuilder(currentModule);
    setShowDemoManager(false);
  };

  // Handle edit existing demo
  const handleEditDemo = (demoId) => {
    const demo = loadDemo(demoId);
    if (demo) {
      loadDemoForEditing(demo);
      setShowDemoManager(false);
    }
  };

  // Handle save demo from builder
  const handleSaveDemo = (demoData) => {
    console.log('Demo saved:', demoData);
    
    // Save to localStorage
    try {
      const storageKey = `demo-${demoData.module}-${demoData.id}`;
      localStorage.setItem(storageKey, JSON.stringify(demoData));
      
      // Also save to index of demos
      const demosIndex = JSON.parse(localStorage.getItem('demos-index') || '[]');
      if (!demosIndex.find(d => d.id === demoData.id)) {
        demosIndex.push({
          id: demoData.id,
          name: demoData.name,
          module: demoData.module,
          storageKey,
          createdAt: new Date().toISOString()
        });
        localStorage.setItem('demos-index', JSON.stringify(demosIndex));
      }
      
      alert(`Demo "${demoData.name}" saved to localStorage!`);
    } catch (err) {
      console.error('Failed to save demo:', err);
      alert('Failed to save demo. Storage might be full.');
    }
  };

  return (
    <div className="d-flex flex-column min-vh-100">
      {/* Topbar - Always show, but change style in builder mode */}
      <div 
        className="topbar" 
        style={{
          backgroundColor: isBuilding && !isPlaying ? 'var(--cmx-gold)' : undefined,
          transition: 'background-color 0.3s ease'
        }}
      >
        
        {/* 1. Brand */}
        <Link to="/" className="brand">
          <img
            src="/assets/brand/codametrix.svg"
            className="logo"
            alt="Codametrix"
          />
          CMX ARGUS
          {isBuilding && !isPlaying && (
            <span 
              className="badge ms-2" 
              style={{ 
                backgroundColor: 'rgba(0,0,0,0.2)', 
                fontSize: '0.7rem',
                fontWeight: '600',
                letterSpacing: '0.5px'
              }}
            >
              DEMO BUILDER
            </span>
          )}
        </Link>

        {/* 2. Tabs */}
        <div className="tabs">
          <Link 
            to="/" 
            className={`tab ${location.pathname === '/' ? 'active' : ''}`}
          >
            Coding Quality
          </Link>
          <Link 
            to="/quality-report" 
            className={`tab ${location.pathname === '/quality-report' ? 'active' : ''}`}
          >
            Quality Report
          </Link>
          <Link 
            to="/customer-validation" 
            className={`tab ${location.pathname === '/customer-validation' ? 'active' : ''}`}
          >
            Customer Validation
          </Link>
          <Link 
            to="/feedback-loop" 
            className={`tab ${location.pathname === '/feedback-loop' ? 'active' : ''}`}
          >
            Feedback Loop
          </Link>
          <Link 
            to="/em-analytics" 
            className={`tab ${location.pathname === '/em-analytics' ? 'active' : ''}`}
          >
            E/M Analytics
          </Link>
          <Link 
            to="/curator" 
            className={`tab ${location.pathname === '/curator' ? 'active' : ''}`}
          >
            Curator
          </Link>
          <div className="tab text-muted" style={{ cursor: 'not-allowed', opacity: 0.6 }}>
            Denials
          </div>
        </div>

        {/* 3. User & Actions */}
        <div className="user-section">
          
          {/* Demo Mode: Show Demo Controls */}
          {isPlaying ? (
            <DemoControls />
          ) : isBuilding ? (
            /* Builder Mode: Demo Builder Split Button with Panel Toggle */
            <div 
              className="btn-group" 
              role="group" 
              style={{ borderRadius: '6px', overflow: 'hidden' }}
            >
              {/* Left: Toggle Builder Panel */}
              <button 
                className="user-button"
                onClick={toggleFloatingPanel}
                title={showFloatingPanel ? 'Hide builder panel' : 'Show builder panel'}
                style={{ 
                  borderRadius: '6px 0 0 6px',
                  borderRight: '1px solid rgba(0,0,0,0.1)',
                  backgroundColor: showFloatingPanel ? 'rgba(255,255,255,0.2)' : undefined
                }}
              >
                <i className="bi bi-hammer"></i>
                <span style={{ marginLeft: '6px' }}>Demo Builder</span>
              </button>
              
              {/* Right: Demo Manager (Three Dots) */}
              <button 
                className="user-button"
                onClick={handleDemoManager}
                title="Manage demos"
                style={{ 
                  borderRadius: '0 6px 6px 0',
                  minWidth: '36px',
                  padding: '0 8px'
                }}
              >
                <i className="bi bi-three-dots-vertical"></i>
              </button>
            </div>
          ) : (
            /* Normal Mode: Edit/Customize/Demo Buttons */
            !isEditMode ? (
              /* Default: Customize and Demo Split Button */
              <>
                <button 
                  className="user-button"
                  onClick={() => setIsEditMode(true)}
                >
                  <i className="bi bi-pencil-square"></i>
                  <span style={{ marginLeft: '6px' }}>Customize</span>
                </button>
                
                {/* Demo Split Button */}
                <div 
                  className="btn-group" 
                  role="group" 
                  style={{ borderRadius: '6px', overflow: 'hidden' }}
                >
                  {/* Left: Play Demo */}
                  <button 
                    className={`user-button ${!hasAssignedDemo ? 'disabled' : ''}`}
                    onClick={handleDemoPlay}
                    disabled={!hasAssignedDemo}
                    title={hasAssignedDemo ? 'Play demo' : 'No demo assigned'}
                    style={{ 
                      borderRadius: '6px 0 0 6px',
                      borderRight: '1px solid rgba(0,0,0,0.1)',
                      opacity: hasAssignedDemo ? 1 : 0.5,
                      cursor: hasAssignedDemo ? 'pointer' : 'not-allowed'
                    }}
                  >
                    <i className="bi bi-play-circle"></i>
                    <span style={{ marginLeft: '6px' }}>Demo</span>
                  </button>
                  
                  {/* Right: Demo Manager (Three Dots) */}
                  <button 
                    className="user-button"
                    onClick={handleDemoManager}
                    title="Manage demos"
                    style={{ 
                      borderRadius: '0 6px 6px 0',
                      minWidth: '36px',
                      padding: '0 8px'
                    }}
                  >
                    <i className="bi bi-three-dots-vertical"></i>
                  </button>
                </div>
              </>
            ) : (
              /* Edit Mode: Connected Button Group */
              <div className="btn-group" role="group" style={{ borderRadius: '6px', overflow: 'hidden' }}>
                {/* Left: Edit Icon (indicator) */}
                <button 
                  className="user-button edit-mode-btn active"
                  style={{ 
                    borderRadius: '6px 0 0 6px',
                    borderRight: '1px solid rgba(0,0,0,0.1)'
                  }}
                  disabled
                >
                  <i className="bi bi-pencil-square"></i>
                </button>
                
                {/* Middle: Add Tile */}
            <button 
                  className="user-button edit-mode-btn active"
                  onClick={() => setShowAddTileModal(true)}
                  title="Add Tile"
                  style={{ 
                    borderRadius: 0,
                    borderRight: '1px solid rgba(0,0,0,0.1)'
                  }}
            >
                  <i className="bi bi-plus-lg"></i>
            </button>
                
                {/* Right: Done */}
                <button 
                  className="user-button edit-mode-btn active"
                  onClick={() => setIsEditMode(false)}
                  style={{ borderRadius: '0 6px 6px 0' }}
                >
                  <i className="bi bi-check-lg" style={{ marginRight: '4px' }}></i>
                  Done
                </button>
              </div>
            )
          )}

          {/* User Profile */}
          <div className="user-button">
            <div className="user-avatar">
              <i className="bi bi-person-fill"></i>
            </div>
            <span className="user-label">
              {user ? (user.displayName || user.user_name || 'User') : 'Sign In'}
            </span>
            <i className="bi bi-chevron-down small opacity-50"></i>
          </div>
        </div>
      </div>

      <main className="flex-grow-1 bg-white" style={{ position: 'relative', overflowX: 'hidden' }}>
        <Outlet context={contextValue} />
        
        {/* Demo overlay for annotations (show when playing demo) */}
        {isPlaying && <DemoOverlay />}
        
        {/* Builder overlay for tile selection and annotations (show in builder mode) */}
        {isBuilding && !isPlaying && <DemoBuilderOverlay />}
        
        {/* Floating Builder Panel (draggable) */}
        {isBuilding && !isPlaying && <FloatingBuilderPanel />}
      </main>

      {/* Demo Manager Modal */}
      <DemoManagerModal
        show={showDemoManager}
        onHide={() => setShowDemoManager(false)}
        module={currentModule}
        onPlayDemo={(demoId) => {
          const demo = loadDemo(demoId);
          if (demo) startDemo(demo);
        }}
        onCreateDemo={handleCreateDemo}
        onEditDemo={handleEditDemo}
      />
    </div>
  );
};

// Wrapper component with DemoProvider and DemoBuilderProvider
const DashboardLayout = ({ user }) => {
  return (
    <DemoProvider>
      <DemoBuilderProvider>
        <DashboardLayoutInner user={user} />
      </DemoBuilderProvider>
    </DemoProvider>
  );
};

export default DashboardLayout;
