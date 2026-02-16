import React, { useCallback } from 'react';
import { Responsive, WidthProvider } from 'react-grid-layout';
import 'react-grid-layout/css/styles.css';
import 'react-resizable/css/styles.css';

// Make the grid responsive to container width
const ResponsiveGridLayout = WidthProvider(Responsive);

/**
 * GridContainer
 * 
 * Wraps react-grid-layout with persistence and edit mode support.
 * Uses a standard 12-column grid with 30px row height.
 * 
 * Props:
 * - layoutId: String identifier for localStorage persistence
 * - layouts: Object with breakpoint layouts { lg: [...], md: [...] }
 * - isEditMode: Boolean - enables drag/resize
 * - onLayoutChange: Callback when layout changes
 * - children: Grid items (must have `key` prop matching layout `i`)
 */
const GridContainer = ({ 
  layoutId = 'default', 
  layouts,
  isEditMode = false, 
  onLayoutChange: onLayoutChangeProp,
  children 
}) => {

  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    // Save to localStorage
    localStorage.setItem(`my_argus_layout_${layoutId}`, JSON.stringify(allLayouts));
    // Notify parent
    onLayoutChangeProp?.(currentLayout, allLayouts);
  }, [layoutId, onLayoutChangeProp]);

  const gridProps = {
    className: "layout",
    
    // Standard 12-column grid
    cols: { lg: 12, md: 10, sm: 6, xs: 4, xxs: 2 },
    
    // Breakpoints for responsiveness
    breakpoints: { lg: 1200, md: 996, sm: 768, xs: 480, xxs: 0 },
    
    // Row height (30px allows fine vertical control)
    rowHeight: 30,
    
    // Spacing
    margin: [16, 16], 
    containerPadding: [16, 16],
    
    // Layout state
    layouts: layouts,
    onLayoutChange: handleLayoutChange,
    
    // Edit mode controls
    isDraggable: isEditMode,
    isResizable: isEditMode,
    
    // Drag by clicking on tile header
    draggableHandle: ".tile-header", 
    
    // Custom resize handle (only visible in edit mode)
    resizeHandle: isEditMode ? (
      <div className="custom-resize-handle">
        <i className="bi bi-arrows-angle-expand"></i>
      </div>
    ) : null,

    // Behavior
    useCSSTransforms: true,
    preventCollision: false,  // Allow items to push each other
    compactType: "vertical",  // Items float up
  };

  return (
    <ResponsiveGridLayout {...gridProps}>
      {children}
    </ResponsiveGridLayout>
  );
};

export default GridContainer;
