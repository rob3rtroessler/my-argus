import React, { useState, useRef, useEffect } from 'react';
import clsx from 'clsx';
import { Dropdown } from 'react-bootstrap';

/**
 * Custom Toggle for Bootstrap Dropdown (Gear Icon)
 */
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
 * Generic tile container for dashboard components.
 * Provides consistent styling, header, and edit mode behavior.
 * 
 * Props:
 * - title: String title of the tile
 * - icon: Bootstrap icon class (e.g. 'bi-bar-chart')
 * - accent: 'purple', 'coral', 'gold', 'blue', 'green' (default: 'purple')
 * - isEditMode: Boolean - enables drag/resize
 * - id: String (tile identifier)
 * - onRemove: Callback for removing this tile
 * - onTitleChange: Callback when title is changed
 * - headerControls: Custom controls to show in the header
 * - children: Tile content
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
  onRemove,
  onTitleChange,
  headerControls,
  ...props
}, ref) => {
  
  const [isRenaming, setIsRenaming] = useState(false);
  const [editedTitle, setEditedTitle] = useState(title);
  const renameInputRef = useRef(null);

  // Update edited title when prop changes
  useEffect(() => {
    setEditedTitle(title);
  }, [title]);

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
      onTitleChange?.(newTitle);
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
    else if (e.key === 'Escape') handleCancelRename();
  };

  // Map accent to CSS variable
  const accentColorVar = {
    purple: 'var(--argus-purple)',
    coral: 'var(--argus-coral)',
    gold: 'var(--argus-gold)',
    blue: 'var(--argus-blue)',
    green: 'var(--argus-green)',
  }[accent] || 'var(--argus-purple)';

  return (
    <div 
      ref={ref}
      style={{ ...style, '--tile-accent': accentColorVar }}
      className={clsx('tile-card', className, { 'edit-mode': isEditMode })}
      onMouseDown={onMouseDown}
      onMouseUp={onMouseUp}
      onTouchEnd={onTouchEnd}
    >
      {/* Header - drag handle in edit mode */}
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
                style={{ width: '140px', fontSize: 'inherit', padding: '2px 6px', height: 'auto' }}
              />
              <button className="btn btn-sm btn-success px-1 py-0" onClick={handleSaveRename} style={{ fontSize: '10px' }}>
                <i className="bi bi-check"></i>
              </button>
              <button className="btn btn-sm btn-outline-secondary px-1 py-0" onClick={handleCancelRename} style={{ fontSize: '10px' }}>
                <i className="bi bi-x"></i>
              </button>
            </div>
          ) : (
            title
          )}
        </div>
        
        <div className="d-flex gap-1 align-items-center" onMouseDown={(e) => e.stopPropagation()}>
          {headerControls && <div className="d-flex gap-1 align-items-center">{headerControls}</div>}
          {badge && <div className="d-flex align-items-center">{badge}</div>}
          {actions && <div className="d-flex gap-1 align-items-center">{actions}</div>}

          {id && (onTitleChange || onRemove) && (
            <Dropdown align="end">
              <Dropdown.Toggle as={GearToggle} />
              <Dropdown.Menu style={{ fontSize: '0.9rem', minWidth: '140px' }}>
                {onTitleChange && (
                  <Dropdown.Item onClick={handleStartRename}>
                    <i className="bi bi-pencil me-2"></i>
                    Rename
                  </Dropdown.Item>
                )}
                {onRemove && (
                  <>
                    <Dropdown.Divider />
                    <Dropdown.Item onClick={onRemove} className="text-danger">
                      <i className="bi bi-trash me-2"></i>
                      Remove
                    </Dropdown.Item>
                  </>
                )}
              </Dropdown.Menu>
            </Dropdown>
          )}
          
          {isEditMode && <i className="bi bi-grip-vertical text-muted opacity-50 ms-2"></i>}
        </div>
      </div>

      {/* Content */}
      <div className="tile-content">
        {children}
      </div>
    </div>
  );
});

export default TileWrapper;
