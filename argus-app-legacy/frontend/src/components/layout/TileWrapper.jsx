import React, { useState, useEffect, useRef, useContext } from 'react';
import clsx from 'clsx';
import { Dropdown } from 'react-bootstrap';
import InTileConnectionView from './InTileConnectionView';
import InTileInfoView from './InTileInfoView';
import CaseFilterContext from '@/modules/coding-quality/context/CaseFilterContext';

/**
 * Hook that safely tries to use CaseFilterContext
 * Returns stub functions if context is not available (e.g., in other modules)
 */
function useTileRegistration() {
  const contextValue = useContext(CaseFilterContext);
  
  // If we're within the CaseFilterProvider, use its functions
  if (contextValue) {
    return {
      registerTile: contextValue.registerTile || (() => {}),
      unregisterTile: contextValue.unregisterTile || (() => {}),
      updateTileTitle: contextValue.updateTileTitle || (() => {}),
      hasContext: true, // Flag to indicate context is available
    };
  }
  
  // Return no-op functions if context not available
  return {
    registerTile: () => {},
    unregisterTile: () => {},
    updateTileTitle: () => {},
    hasContext: false, // Context not available
  };
}

// Custom Toggle for Bootstrap Dropdown to use our Gear Icon
const GearToggle = React.forwardRef(({ onClick }, ref) => (
  <button
    className="btn btn-sm btn-icon-border"
    ref={ref}
    onClick={(e) => {
      e.preventDefault();
      onClick(e);
    }}
    title="Tile Settings"
  >
    <i className="bi bi-gear"></i>
  </button>
));

/**
 * TileWrapper
 * 
 * Props:
 * - title: String title of the tile
 * - icon: Bootstrap icon class (e.g. 'bi-bar-chart')
 * - accent: 'purple', 'coral', 'gold' (default: 'purple')
 * - isEditMode: Boolean
 * - id: String (Required for connections)
 * - tileType: String (Required for connections, from TILE_TYPES)
 * - onRemove: Callback for removing this tile
 * - onTitleChange: Callback when title is changed
 */
const TileWrapper = React.forwardRef(({ 
  title, 
  icon, 
  accent = 'purple',
  children,
  style,
  className,
  badge,
  actions,
  onMouseDown,
  onMouseUp,
  onTouchEnd,
  isEditMode,
  id,
  tileType,
  onRemove,
  onTitleChange,
  onRename, // Alias for onTitleChange (backwards compat)
  headerControls, // Custom controls to show in the header
  dataFlowBadge, // DataFlowBadge component to display
  // eslint-disable-next-line no-unused-vars
  ...props // Capture any extra props but don't spread to DOM
}, ref) => {
  
  const [viewMode, setViewMode] = useState('DEFAULT');
  const [isRenaming, setIsRenaming] = useState(false);
  const [editedTitle, setEditedTitle] = useState(title);
  const renameInputRef = useRef(null);
  
  // Get context for tile registration (works across different modules)
  const { registerTile, unregisterTile, updateTileTitle, hasContext } = useTileRegistration();

  // Register tile on mount, unregister on unmount
  useEffect(() => {
    if (id && tileType) {
      registerTile(id, tileType, title);
      return () => unregisterTile(id);
    }
  }, [id, tileType]); // eslint-disable-line react-hooks/exhaustive-deps

  // Update registry when title changes externally
  useEffect(() => {
    if (id && title) {
      updateTileTitle(id, title);
      setEditedTitle(title);
    }
  }, [id, title, updateTileTitle]);

  // Focus input when renaming starts
  useEffect(() => {
    if (isRenaming && renameInputRef.current) {
      renameInputRef.current.focus();
      renameInputRef.current.select();
    }
  }, [isRenaming]);

  const handleStartRename = () => {
    setEditedTitle(title);
    setIsRenaming(true);
  };

  const handleSaveRename = () => {
    const newTitle = editedTitle.trim();
    if (newTitle && newTitle !== title) {
      (onTitleChange || onRename)?.(newTitle);
      updateTileTitle(id, newTitle);
    } else {
      setEditedTitle(title);
    }
    setIsRenaming(false);
  };

  const handleCancelRename = () => {
    setEditedTitle(title);
    setIsRenaming(false);
  };

  const handleRenameKeyDown = (e) => {
    if (e.key === 'Enter') {
      handleSaveRename();
    } else if (e.key === 'Escape') {
      handleCancelRename();
    }
  };

  const accentColorVar = {
    purple: 'var(--cmx-purple)',
    coral: 'var(--cmx-coral)',
    gold: 'var(--cmx-gold)',
    lilac: 'var(--cmx-lilac)',
    orange: 'var(--cmx-coral)',
  }[accent] || 'var(--cmx-purple)';

  const renderContent = () => {
      switch (viewMode) {
          case 'CONNECTIONS':
              // Only render connections view if CaseFilterContext is available
              if (hasContext) {
              return <InTileConnectionView tileId={id} tileType={tileType} onBack={() => setViewMode('DEFAULT')} />;
              }
              return children;
          case 'INFO':
              return <InTileInfoView title={title} tileType={tileType} onBack={() => setViewMode('DEFAULT')} />;
          default:
              return children;
      }
  };

  return (
    <div 
      ref={ref}
      data-tile-id={id}
      style={{ ...style, '--tile-accent': accentColorVar }}
      className={clsx('tile-card', className, { 'edit-mode': isEditMode })}
      onMouseDown={onMouseDown}
      onMouseUp={onMouseUp}
      onTouchEnd={onTouchEnd}
    >
      {/* Header IS the drag handle now */}
      <div className={clsx("tile-header", { "cursor-grab": isEditMode && !isRenaming })}>
        <div className="tile-title">
          {icon && <i className={`bi ${icon} me-2 text-muted`}></i>}
          
          {isRenaming ? (
            <div className="d-flex align-items-center gap-1" onClick={e => e.stopPropagation()} onMouseDown={e => e.stopPropagation()}>
              <input
                ref={renameInputRef}
                type="text"
                value={editedTitle}
                onChange={(e) => setEditedTitle(e.target.value)}
                onKeyDown={handleRenameKeyDown}
                onBlur={handleSaveRename}
                className="form-control form-control-sm"
                style={{ 
                  width: '140px', 
                  fontSize: 'inherit',
                  padding: '2px 6px',
                  height: 'auto'
                }}
              />
              <button 
                className="btn btn-sm btn-success px-1 py-0"
                onClick={handleSaveRename}
                style={{ fontSize: '10px' }}
              >
                <i className="bi bi-check"></i>
              </button>
              <button 
                className="btn btn-sm btn-outline-secondary px-1 py-0"
                onClick={handleCancelRename}
                style={{ fontSize: '10px' }}
              >
                <i className="bi bi-x"></i>
              </button>
            </div>
          ) : (
            title
          )}
        </div>
        
        <div className="d-flex gap-1 align-items-center" onMouseDown={(e) => e.stopPropagation()}>
           {dataFlowBadge && <div className="d-flex align-items-center">{dataFlowBadge}</div>}
           {headerControls && <div className="d-flex gap-1 align-items-center">{headerControls}</div>}
           {badge && <div className="d-flex align-items-center">{badge}</div>}
           {actions && <div className="d-flex gap-1 align-items-center">{actions}</div>}

           {id && tileType && (
               <Dropdown align="end">
                   <Dropdown.Toggle as={GearToggle} />

                   <Dropdown.Menu style={{ fontSize: '0.9rem', minWidth: '160px' }}>
                       <Dropdown.Header className="text-uppercase small fw-bold py-1 text-muted" style={{ fontSize: '0.7rem' }}>View Mode</Dropdown.Header>
                       
                       <Dropdown.Item 
                           active={viewMode === 'DEFAULT'} 
                           onClick={() => setViewMode('DEFAULT')}
                       >
                           Default
                       </Dropdown.Item>
                       
                       <Dropdown.Item 
                           active={viewMode === 'INFO'} 
                           onClick={() => setViewMode('INFO')}
                       >
                           Info
                       </Dropdown.Item>
                       
                      {/* Only show Connections when CaseFilterContext is available */}
                      {hasContext && (
                       <Dropdown.Item 
                           active={viewMode === 'CONNECTIONS'} 
                           onClick={() => setViewMode('CONNECTIONS')}
                       >
                           Connections
                       </Dropdown.Item>
                      )}
                       
                       {(onTitleChange || onRename || onRemove) && <Dropdown.Divider />}
                       
                       {(onTitleChange || onRename) && (
                           <Dropdown.Item onClick={handleStartRename}>
                               <i className="bi bi-pencil me-2"></i>
                               Rename Tile
                           </Dropdown.Item>
                       )}
                       
                       {onRemove && (
                           <Dropdown.Item 
                               onClick={onRemove}
                               className="text-danger"
                           >
                               <i className="bi bi-trash me-2"></i>
                               Remove Tile
                           </Dropdown.Item>
                       )}
                   </Dropdown.Menu>
               </Dropdown>
           )}
           
           {isEditMode && <i className="bi bi-grip-vertical text-muted opacity-50 ms-2"></i>}
        </div>
      </div>

      <div className="tile-content">
        {renderContent()}
      </div>
    </div>
  );
});

export default TileWrapper;
