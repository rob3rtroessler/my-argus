/**
 * E/M Analytics Tile Wrapper
 *
 * Same as shared TileWrapper but uses EMContext for tile registration and connections.
 * Adds "Connections" to the gear dropdown so users can see and adjust which tiles feed into this tile.
 */
import React, { useState, useEffect, useRef } from 'react';
import clsx from 'clsx';
import { Dropdown } from 'react-bootstrap';
import InTileInfoView from '@/components/layout/InTileInfoView';
import EMInTileConnectionView from './EMInTileConnectionView';
import { useEMContext } from '../context/EMContext';

const GearToggle = React.forwardRef(({ onClick }, ref) => (
  <button
    type="button"
    className="btn btn-sm btn-icon-border"
    ref={ref}
    onClick={(e) => {
      e.preventDefault();
      onClick(e);
    }}
    title="Tile Settings"
  >
    <i className="bi bi-gear" />
  </button>
));

const EMTileWrapper = React.forwardRef(({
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
  onRename,
  headerControls,
  dataFlowBadge,
  ...props
}, ref) => {
  const [viewMode, setViewMode] = useState('DEFAULT');
  const [isRenaming, setIsRenaming] = useState(false);
  const [editedTitle, setEditedTitle] = useState(title);
  const renameInputRef = useRef(null);

  const { registerTile, unregisterTile, updateTileTitle, getTileDataFlowBadgeVisibility, setTileDataFlowBadgeVisibility } = useEMContext();
  
  // Get tile-specific data flow badge visibility
  const showDataFlowBadge = getTileDataFlowBadgeVisibility(id);

  useEffect(() => {
    if (id && tileType) {
      registerTile(id, tileType, title);
      return () => unregisterTile(id);
    }
  }, [id, tileType, registerTile, unregisterTile]);

  useEffect(() => {
    if (id && title) {
      updateTileTitle(id, title);
      setEditedTitle(title);
    }
  }, [id, title, updateTileTitle]);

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
    if (e.key === 'Enter') handleSaveRename();
    if (e.key === 'Escape') handleCancelRename();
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
        return <EMInTileConnectionView tileId={id} tileType={tileType} onBack={() => setViewMode('DEFAULT')} />;
      case 'INFO':
        return <InTileInfoView title={title} tileType={tileType} onBack={() => setViewMode('DEFAULT')} />;
      default:
        return children;
    }
  };

  return (
    <div
      ref={ref}
      style={{ ...style, '--tile-accent': accentColorVar }}
      className={clsx('tile-card', className, { 'edit-mode': isEditMode })}
      onMouseDown={onMouseDown}
      onMouseUp={onMouseUp}
      onTouchEnd={onTouchEnd}
    >
      <div className={clsx('tile-header', { 'cursor-grab': isEditMode && !isRenaming })}>
        <div className="tile-title">
          {icon && <i className={`bi ${icon} me-2 text-muted`} />}
          {isRenaming ? (
            <div className="d-flex align-items-center gap-1" onClick={(e) => e.stopPropagation()} onMouseDown={(e) => e.stopPropagation()}>
              <input
                ref={renameInputRef}
                type="text"
                value={editedTitle}
                onChange={(e) => setEditedTitle(e.target.value)}
                onKeyDown={handleRenameKeyDown}
                onBlur={handleSaveRename}
                className="form-control form-control-sm"
                style={{ width: '140px', fontSize: 'inherit', padding: '2px 6px', height: 'auto' }}
              />
              <button type="button" className="btn btn-sm btn-success px-1 py-0" style={{ fontSize: '10px' }} onClick={handleSaveRename}>
                <i className="bi bi-check" />
              </button>
              <button type="button" className="btn btn-sm btn-outline-secondary px-1 py-0" style={{ fontSize: '10px' }} onClick={handleCancelRename}>
                <i className="bi bi-x" />
              </button>
            </div>
          ) : (
            title
          )}
        </div>
        <div className="d-flex gap-1 align-items-center" onMouseDown={(e) => e.stopPropagation()}>
          {showDataFlowBadge && dataFlowBadge && <div className="d-flex align-items-center">{dataFlowBadge}</div>}
          {headerControls && <div className="d-flex gap-1 align-items-center">{headerControls}</div>}
          {badge && <div className="d-flex align-items-center">{badge}</div>}
          {actions && <div className="d-flex gap-1 align-items-center">{actions}</div>}
          {id && tileType && (
            <Dropdown align="end">
              <Dropdown.Toggle as={GearToggle} />
              <Dropdown.Menu style={{ fontSize: '0.9rem', minWidth: '160px' }}>
                <Dropdown.Header className="text-uppercase small fw-bold py-1 text-muted" style={{ fontSize: '0.7rem' }}>
                  View Mode
                </Dropdown.Header>
                <Dropdown.Item active={viewMode === 'DEFAULT'} onClick={() => setViewMode('DEFAULT')}>
                  Default
                </Dropdown.Item>
                <Dropdown.Item active={viewMode === 'INFO'} onClick={() => setViewMode('INFO')}>
                  Info
                </Dropdown.Item>
                <div className="d-flex align-items-center justify-content-between px-3 py-2 dropdown-item-text">
                  <span
                    role="button"
                    tabIndex={0}
                    className={viewMode === 'CONNECTIONS' ? 'active' : ''}
                    onClick={() => setViewMode('CONNECTIONS')}
                    onKeyDown={(e) => { if (e.key === 'Enter' || e.key === ' ') setViewMode('CONNECTIONS'); }}
                  >
                    Connections
                  </span>
                  <span className="mx-2 text-muted" style={{ fontSize: '10px' }}>|</span>
                  <button
                    type="button"
                    className="btn btn-sm p-0 border-0 bg-transparent"
                    style={{ color: showDataFlowBadge ? 'var(--cmx-purple)' : '#adb5bd' }}
                    onClick={(e) => { e.stopPropagation(); setTileDataFlowBadgeVisibility(id, !showDataFlowBadge); }}
                    title={showDataFlowBadge ? 'Hide data flow badge' : 'Show data flow badge'}
                  >
                    <i className="bi bi-link-45deg" style={{ fontSize: '1rem' }} />
                  </button>
                </div>
                {(onTitleChange || onRename || onRemove) && <Dropdown.Divider />}
                {(onTitleChange || onRename) && (
                  <Dropdown.Item onClick={handleStartRename}>
                    <i className="bi bi-pencil me-2" />
                    Rename Tile
                  </Dropdown.Item>
                )}
                {onRemove && (
                  <Dropdown.Item onClick={onRemove} className="text-danger">
                    <i className="bi bi-trash me-2" />
                    Remove Tile
                  </Dropdown.Item>
                )}
              </Dropdown.Menu>
            </Dropdown>
          )}
          {isEditMode && <i className="bi bi-grip-vertical text-muted opacity-50 ms-2" />}
        </div>
      </div>
      <div className="tile-content">
        {renderContent()}
      </div>
    </div>
  );
});

EMTileWrapper.displayName = 'EMTileWrapper';
export default EMTileWrapper;
