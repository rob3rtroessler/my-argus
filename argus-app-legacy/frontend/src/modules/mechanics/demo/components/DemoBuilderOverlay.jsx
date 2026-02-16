// Demo Builder Overlay - Interactive annotation placement and tile highlighting
import React, { useState, useRef, useEffect } from 'react';
import { useDemoBuilder } from '../context/DemoBuilderContext';

const DemoBuilderOverlay = () => {
  const {
    isBuilding,
    isPreviewing,
    currentSlide,
    selectedAnnotation,
    setSelectedAnnotation,
    addAnnotation,
    updateAnnotation,
    deleteAnnotation,
    arrowModeAnnotationId,
    setArrowModeAnnotationId,
    toggleTile
  } = useDemoBuilder();

  const [annotationMode, setAnnotationMode] = useState(false);
  const [drawingArrow, setDrawingArrow] = useState(null); // { fromAnnotation, fromPoint, startX, startY, toX, toY }
  const [arrowPositions, setArrowPositions] = useState({});
  const overlayRef = useRef(null);

  // ESC key to exit modes
  React.useEffect(() => {
    const handleKeyDown = (e) => {
      if (e.key === 'Escape') {
        if (drawingArrow) {
          setDrawingArrow(null);
        } else if (arrowModeAnnotationId) {
          setArrowModeAnnotationId(null);
        } else if (annotationMode) {
          setAnnotationMode(false);
        } else if (selectedAnnotation) {
          setSelectedAnnotation(null);
        }
      }
    };
    document.addEventListener('keydown', handleKeyDown);
    return () => document.removeEventListener('keydown', handleKeyDown);
  }, [annotationMode, arrowModeAnnotationId, drawingArrow, selectedAnnotation, setArrowModeAnnotationId, setSelectedAnnotation]);

  // Handle click on canvas to place annotation
  const handleCanvasClick = (e) => {
    if (!annotationMode) return;
    if (e.target !== overlayRef.current) return;

    const rect = overlayRef.current.getBoundingClientRect();
    const x = ((e.clientX - rect.left) / rect.width) * 100;
    const y = ((e.clientY - rect.top) / rect.height) * 100;

    // Add new text annotation
    const id = addAnnotation({
      type: 'text',
      position: { x, y },
      text: 'New annotation',
      style: {
        fontSize: '18px',
        color: '#ffffff',
        backgroundColor: 'rgba(123, 31, 162, 0.95)',
        padding: '12px 16px',
        borderRadius: '8px',
        maxWidth: '300px'
      }
    });

    setSelectedAnnotation(id);
    setAnnotationMode(false);
  };

  // Track arrow positions for all annotations with targets
  useEffect(() => {
    const updateArrowPositions = () => {
      const newPositions = {};
      
      currentSlide.annotations.forEach(annotation => {
        if (annotation.target) {
          // Get annotation element position
          const annotationEl = document.querySelector(`[data-annotation-id="${annotation.id}"]`);
          
          if (annotationEl) {
            const annotationRect = annotationEl.getBoundingClientRect();
            
            // Calculate start position based on connection point
            let startX, startY;
            const connectionPoint = annotation.connectionPoint || 'right';
            
            switch(connectionPoint) {
              case 'top':
                startX = annotationRect.left + annotationRect.width / 2;
                startY = annotationRect.top;
                break;
              case 'bottom':
                startX = annotationRect.left + annotationRect.width / 2;
                startY = annotationRect.bottom;
                break;
              case 'left':
                startX = annotationRect.left;
                startY = annotationRect.top + annotationRect.height / 2;
                break;
              case 'right':
              default:
                startX = annotationRect.right;
                startY = annotationRect.top + annotationRect.height / 2;
                break;
            }
            
            // Calculate end position - handle both coordinate-based and selector-based targets
            let endX, endY;
            if (typeof annotation.target === 'object' && annotation.target.x !== undefined) {
              // Coordinate-based target (percentage)
              endX = (annotation.target.x / 100) * window.innerWidth;
              endY = (annotation.target.y / 100) * window.innerHeight;
            } else {
              // Legacy selector-based target
              const targetEl = document.querySelector(annotation.target);
              if (targetEl) {
                const targetRect = targetEl.getBoundingClientRect();
                endX = targetRect.left + targetRect.width / 2;
                endY = targetRect.top + targetRect.height / 2;
              }
            }
            
            if (endX !== undefined && endY !== undefined) {
              newPositions[annotation.id] = { startX, startY, endX, endY };
            }
          }
        }
      });
      
      setArrowPositions(newPositions);
    };
    
    updateArrowPositions();
    window.addEventListener('resize', updateArrowPositions);
    window.addEventListener('scroll', updateArrowPositions);
    
    // Update frequently to catch tile movements
    const interval = setInterval(updateArrowPositions, 100);
    
    return () => {
      window.removeEventListener('resize', updateArrowPositions);
      window.removeEventListener('scroll', updateArrowPositions);
      clearInterval(interval);
    };
  }, [currentSlide.annotations]);

  // Handle arrow drawing (mouse move and mouse up)
  React.useEffect(() => {
    if (!drawingArrow) return;

    const handleMouseMove = (e) => {
      setDrawingArrow(prev => ({
        ...prev,
        toX: e.clientX,
        toY: e.clientY
      }));
    };

    const handleMouseUp = (e) => {
      // Convert screen coordinates to percentage of viewport
      const targetX = (e.clientX / window.innerWidth) * 100;
      const targetY = (e.clientY / window.innerHeight) * 100;
      
      // Update annotation with target coordinates and connection point
      updateAnnotation(drawingArrow.fromAnnotation, { 
        target: { x: targetX, y: targetY },
        connectionPoint: drawingArrow.fromPoint
      });
      
      // Turn off arrow mode after successful connection
      setArrowModeAnnotationId(null);
      setDrawingArrow(null);
    };

    document.addEventListener('mousemove', handleMouseMove);
    document.addEventListener('mouseup', handleMouseUp);
    
    return () => {
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
    };
  }, [drawingArrow, updateAnnotation, setArrowModeAnnotationId]);

  return (
    <>
      {/* Annotation mode overlay (only when enabled) */}
      {annotationMode && (
        <div
          ref={overlayRef}
          onClick={handleCanvasClick}
          style={{
            position: 'fixed',
            top: 0,
            left: 0,
            right: 0,
            bottom: 0,
            backgroundColor: 'rgba(123, 31, 162, 0.1)',
            cursor: 'crosshair',
            zIndex: 1060,
            pointerEvents: 'all'
          }}
        >
          <div
            style={{
              position: 'absolute',
              top: '50%',
              left: '50%',
              transform: 'translate(-50%, -50%)',
              textAlign: 'center',
              pointerEvents: 'none'
            }}
          >
            <div
              style={{
                backgroundColor: 'var(--cmx-purple)',
                color: 'white',
                padding: '20px 32px',
                borderRadius: '12px',
                fontSize: '1.1rem',
                fontWeight: '600',
                boxShadow: '0 4px 16px rgba(0,0,0,0.3)',
                marginBottom: '16px'
              }}
            >
              <i className="bi bi-cursor-fill me-2"></i>
              Click anywhere to add text annotation
            </div>
            <button
              onClick={(e) => {
                e.stopPropagation();
                setAnnotationMode(false);
              }}
              style={{
                backgroundColor: 'white',
                color: '#333',
                border: 'none',
                padding: '10px 24px',
                borderRadius: '8px',
                fontSize: '0.9rem',
                fontWeight: '600',
                cursor: 'pointer',
                pointerEvents: 'auto',
                boxShadow: '0 2px 8px rgba(0,0,0,0.2)'
              }}
            >
              <i className="bi bi-x-lg me-2"></i>
              Cancel (ESC)
            </button>
          </div>
        </div>
      )}

      {/* Render annotations */}
      {currentSlide.annotations.map((annotation) => (
        <AnnotationElement
          key={annotation.id}
          annotation={annotation}
          isSelected={selectedAnnotation === annotation.id}
          isInArrowMode={arrowModeAnnotationId === annotation.id}
          onSelect={() => setSelectedAnnotation(annotation.id)}
          onUpdate={(updates) => updateAnnotation(annotation.id, updates)}
          onDelete={() => deleteAnnotation(annotation.id)}
          onStartArrow={(point) => {
            const rect = document.querySelector(`[data-annotation-id="${annotation.id}"]`)?.getBoundingClientRect();
            if (rect) {
              let startX, startY;
              switch(point) {
                case 'top': startX = rect.left + rect.width / 2; startY = rect.top; break;
                case 'bottom': startX = rect.left + rect.width / 2; startY = rect.bottom; break;
                case 'left': startX = rect.left; startY = rect.top + rect.height / 2; break;
                case 'right': startX = rect.right; startY = rect.top + rect.height / 2; break;
                default: startX = rect.left; startY = rect.top;
              }
              setDrawingArrow({
                fromAnnotation: annotation.id,
                fromPoint: point,
                startX,
                startY,
                toX: startX,
                toY: startY
              });
            }
          }}
        />
      ))}

      {/* Render connected arrows */}
      {Object.keys(arrowPositions).length > 0 && (
        <svg
          style={{
            position: 'fixed',
            top: 0,
            left: 0,
            width: '100%',
            height: '100%',
            pointerEvents: 'none',
            zIndex: 1049
          }}
        >
          <defs>
            <marker
              id="arrowhead-connected"
              markerWidth="10"
              markerHeight="10"
              refX="9"
              refY="3"
              orient="auto"
            >
              <polygon
                points="0 0, 10 3, 0 6"
                fill="var(--cmx-purple)"
              />
            </marker>
          </defs>
          {Object.entries(arrowPositions).map(([annotationId, pos]) => (
            <line
              key={annotationId}
              x1={pos.startX}
              y1={pos.startY}
              x2={pos.endX}
              y2={pos.endY}
              stroke="var(--cmx-purple)"
              strokeWidth="2"
              markerEnd="url(#arrowhead-connected)"
            />
          ))}
        </svg>
      )}

      {/* Arrow being drawn */}
      {drawingArrow && (
        <svg
          style={{
            position: 'fixed',
            top: 0,
            left: 0,
            width: '100%',
            height: '100%',
            pointerEvents: 'none',
            zIndex: 1055
          }}
        >
          <defs>
            <marker
              id="arrowhead-drawing"
              markerWidth="10"
              markerHeight="10"
              refX="9"
              refY="3"
              orient="auto"
            >
              <polygon
                points="0 0, 10 3, 0 6"
                fill="var(--cmx-purple)"
              />
            </marker>
          </defs>
          <line
            x1={drawingArrow.startX}
            y1={drawingArrow.startY}
            x2={drawingArrow.toX}
            y2={drawingArrow.toY}
            stroke="var(--cmx-purple)"
            strokeWidth="2"
            strokeDasharray="5,5"
            markerEnd="url(#arrowhead-drawing)"
          />
        </svg>
      )}

      {/* Helper text */}
      {!selectedAnnotation && !annotationMode && !arrowModeAnnotationId && (
        <div
          style={{
            position: 'fixed',
            bottom: '20px',
            right: '20px',
            backgroundColor: 'rgba(255, 255, 255, 0.95)',
            color: '#000',
            padding: '10px 14px',
            borderRadius: '8px',
            fontSize: '0.75rem',
            zIndex: 1000,
            pointerEvents: 'none',
            boxShadow: '0 2px 8px rgba(0,0,0,0.15)',
            maxWidth: '220px',
            border: '1px solid var(--line)'
          }}
        >
          <div className="fw-bold mb-1" style={{ fontSize: '0.8rem' }}>
            <i className="bi bi-lightbulb-fill me-1" style={{ color: 'var(--cmx-gold)' }}></i>
            Quick Guide
          </div>
          <div style={{ lineHeight: '1.5' }}>
            • <strong>Drag header</strong> to move tiles<br/>
            • <strong>Drag corner</strong> to resize tiles<br/>
            • Use panel to manage content
          </div>
        </div>
      )}

      {/* Arrow mode helper */}
      {arrowModeAnnotationId && (
        <div
          style={{
            position: 'fixed',
            bottom: '20px',
            right: '20px',
            backgroundColor: 'rgba(207, 193, 127, 0.95)',
            color: '#000',
            padding: '10px 14px',
            borderRadius: '8px',
            fontSize: '0.75rem',
            zIndex: 1000,
            pointerEvents: 'none',
            boxShadow: '0 2px 8px rgba(0,0,0,0.15)',
            maxWidth: '240px',
            fontWeight: '600',
            border: '2px solid var(--cmx-gold)'
          }}
        >
          <i className="bi bi-arrow-right-circle me-2" style={{ color: 'var(--cmx-purple)' }}></i>
          Click a purple dot on the text, then drag to anywhere on screen
        </div>
      )}
    </>
  );
};

// Individual annotation element
const AnnotationElement = ({ annotation, isSelected, isInArrowMode, onSelect, onUpdate, onDelete, onStartArrow }) => {
  const [isDragging, setIsDragging] = useState(false);
  const [dragStart, setDragStart] = useState({ x: 0, y: 0 });

  const handleMouseDown = (e) => {
    // Don't drag if clicking connection point in arrow mode
    if (isInArrowMode || e.target.classList.contains('connection-point')) return;
    
    e.stopPropagation();
    onSelect();
    setIsDragging(true);
    setDragStart({
      x: e.clientX - (annotation.position.x * window.innerWidth / 100),
      y: e.clientY - (annotation.position.y * window.innerHeight / 100)
    });
  };

  const handleMouseMove = (e) => {
    if (!isDragging) return;

    const newX = ((e.clientX - dragStart.x) / window.innerWidth) * 100;
    const newY = ((e.clientY - dragStart.y) / window.innerHeight) * 100;

    onUpdate({
      position: {
        x: Math.max(0, Math.min(100, newX)),
        y: Math.max(0, Math.min(100, newY))
      }
    });
  };

  const handleMouseUp = () => {
    setIsDragging(false);
  };

  React.useEffect(() => {
    if (isDragging) {
      window.addEventListener('mousemove', handleMouseMove);
      window.addEventListener('mouseup', handleMouseUp);
      return () => {
        window.removeEventListener('mousemove', handleMouseMove);
        window.removeEventListener('mouseup', handleMouseUp);
      };
    }
  }, [isDragging]);

  if (annotation.type !== 'text') return null;

  const connectionPointStyle = {
    position: 'absolute',
    width: '14px',
    height: '14px',
    backgroundColor: 'var(--cmx-purple)',
    border: '2px solid white',
    borderRadius: '50%',
    cursor: 'crosshair',
    zIndex: 10,
    pointerEvents: 'all',
    boxShadow: '0 2px 4px rgba(0,0,0,0.3)'
  };

  return (
    <div
      data-annotation-id={annotation.id}
      onMouseDown={handleMouseDown}
      style={{
        position: 'fixed',
        left: `${annotation.position.x}%`,
        top: `${annotation.position.y}%`,
        transform: 'translate(-50%, -50%)',
        cursor: isDragging ? 'grabbing' : (isInArrowMode ? 'default' : 'grab'),
        pointerEvents: 'all',
        zIndex: isSelected || isInArrowMode ? 1051 : 1050,
        border: isSelected || isInArrowMode ? '2px solid var(--cmx-purple)' : '2px solid transparent',
        ...annotation.style
      }}
    >
      {annotation.text}
      
      {/* Connection points (only show when THIS annotation is in arrow mode) */}
      {isInArrowMode && (
        <>
          {/* Top */}
          <div
            className="connection-point"
            style={{
              ...connectionPointStyle,
              top: '-6px',
              left: '50%',
              transform: 'translateX(-50%)'
            }}
            onMouseDown={(e) => {
              e.stopPropagation();
              onStartArrow('top');
            }}
          />
          {/* Bottom */}
          <div
            className="connection-point"
            style={{
              ...connectionPointStyle,
              bottom: '-6px',
              left: '50%',
              transform: 'translateX(-50%)'
            }}
            onMouseDown={(e) => {
              e.stopPropagation();
              onStartArrow('bottom');
            }}
          />
          {/* Left */}
          <div
            className="connection-point"
            style={{
              ...connectionPointStyle,
              left: '-6px',
              top: '50%',
              transform: 'translateY(-50%)'
            }}
            onMouseDown={(e) => {
              e.stopPropagation();
              onStartArrow('left');
            }}
          />
          {/* Right */}
          <div
            className="connection-point"
            style={{
              ...connectionPointStyle,
              right: '-6px',
              top: '50%',
              transform: 'translateY(-50%)'
            }}
            onMouseDown={(e) => {
              e.stopPropagation();
              onStartArrow('right');
            }}
          />
        </>
      )}
    </div>
  );
};

// No badge overlay needed - tile selection happens in panel

export default DemoBuilderOverlay;
