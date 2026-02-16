import React, { useCallback } from 'react';
import { Responsive, WidthProvider } from 'react-grid-layout';
import 'react-grid-layout/css/styles.css';
import 'react-resizable/css/styles.css';

// Use WidthProvider to make the grid responsive
const ResponsiveGridLayout = WidthProvider(Responsive);

/**
 * GridContainer
 * 
 * Wraps react-grid-layout with persistence and edit mode.
 * Industry Standard: 12-column grid, Row Height 30px (standard height unit)
 * 
 * FULLY CONTROLLED - parent owns the layouts state.
 */
const GridContainer = ({ 
  layoutId = 'default_dashboard', 
  layouts,
  isEditMode = false, 
  onLayoutChange: onLayoutChangeProp,
  children 
}) => {

  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    // Save to localStorage
    localStorage.setItem(`argus_layout_${layoutId}`, JSON.stringify(allLayouts));
    // Notify parent
    onLayoutChangeProp?.(currentLayout, allLayouts);
  }, [layoutId, onLayoutChangeProp]);

  const gridProps = {
    className: "layout",
    // Standard 12-column grid
    cols: { lg: 12, md: 10, sm: 6, xs: 4, xxs: 2 },
    // Breakpoints for responsiveness
    breakpoints: { lg: 1200, md: 996, sm: 768, xs: 480, xxs: 0 },
    // Row height of 30px allows for finer vertical control than 12px
    rowHeight: 30,
    // Standard gap
    margin: [16, 16], 
    containerPadding: [16, 16],
    
    layouts: layouts,
    onLayoutChange: handleLayoutChange,
    
    isDraggable: isEditMode,
    isResizable: isEditMode,
    
    // DRAG UX: Drag by clicking anywhere on the header
    draggableHandle: ".tile-header", 
    
    // CUSTOM RESIZE HANDLE (Only render if editable)
    resizeHandle: isEditMode ? (
      <div className="custom-resize-handle">
        <i className="bi bi-arrows-angle-expand"></i>
      </div>
    ) : null,

    // Visuals
    useCSSTransforms: true,
    preventCollision: false, // Allow items to push each other (standard dashboard behavior)
    compactType: "vertical", // Items float up (standard)
  };

  return (
    <ResponsiveGridLayout {...gridProps}>
      {children}
    </ResponsiveGridLayout>
  );
};

export default GridContainer;
