// Floating Builder Panel - Photoshop-style panel with icon sidebar
import React, { useState, useRef, useEffect } from 'react';
import { useDemoBuilder } from '../context/DemoBuilderContext';

const FloatingBuilderPanel = () => {
  const {
    demo,
    currentSlideIndex,
    currentSlide,
    setCurrentSlideIndex,
    updateSlide,
    deleteSlide,
    updateMetadata,
    addSlide,
    addAnnotation,
    updateAnnotation,
    deleteAnnotation,
    setSelectedAnnotation,
    arrowModeAnnotationId,
    setArrowModeAnnotationId,
    showFloatingPanel,
    toggleFloatingPanel,
    handleSaveDemo,
    handlePreview,
    exitBuilder
  } = useDemoBuilder();

  const [position, setPosition] = useState({ x: 20, y: 100 });
  const [isDragging, setIsDragging] = useState(false);
  const [dragOffset, setDragOffset] = useState({ x: 0, y: 0 });
  const [isMinimized, setIsMinimized] = useState(false);
  const [openPanels, setOpenPanels] = useState(['slides']); // Array of open panel IDs
  const [tooltipText, setTooltipText] = useState('');
  const panelRef = useRef(null);

  // Handle drag start
  const handleMouseDown = (e) => {
    if (e.target.closest('.panel-content-area, .icon-button')) return; // Don't drag from content or icons
    
    const rect = panelRef.current.getBoundingClientRect();
    setIsDragging(true);
    setDragOffset({
      x: e.clientX - rect.left,
      y: e.clientY - rect.top
    });
  };

  // Handle dragging
  useEffect(() => {
    if (!isDragging) return;

    const handleMouseMove = (e) => {
      setPosition({
        x: e.clientX - dragOffset.x,
        y: e.clientY - dragOffset.y
      });
    };

    const handleMouseUp = () => {
      setIsDragging(false);
    };

    document.addEventListener('mousemove', handleMouseMove);
    document.addEventListener('mouseup', handleMouseUp);

    return () => {
      document.removeEventListener('mousemove', handleMouseMove);
      document.removeEventListener('mouseup', handleMouseUp);
    };
  }, [isDragging, dragOffset]);

  // Toggle panel open/close
  const togglePanel = (panelId) => {
    setOpenPanels(prev => 
      prev.includes(panelId) 
        ? prev.filter(id => id !== panelId)
        : [...prev, panelId]
    );
  };

  if (!demo || !showFloatingPanel) return null;

  return (
    <div
      ref={panelRef}
      className="floating-builder-panel"
      style={{
        position: 'fixed',
        left: `${position.x}px`,
        top: `${position.y}px`,
        width: isMinimized ? '80px' : '400px',
        maxHeight: isMinimized ? '60px' : '80vh',
        backgroundColor: '#fffdf8',
        border: '2px solid rgba(207, 193, 127, 0.5)',
        borderRadius: '12px',
        boxShadow: '0 8px 24px rgba(180, 160, 100, 0.15)',
        zIndex: 1100,
        cursor: isDragging ? 'grabbing' : 'default',
        overflow: 'hidden',
        display: 'flex',
        flexDirection: 'row'
      }}
    >
      {/* Icon Sidebar */}
      <div
        style={{
          width: '50px',
          backgroundColor: 'rgba(207, 193, 127, 0.2)',
          display: 'flex',
          flexDirection: 'column',
          alignItems: 'center',
          padding: '8px 0',
          borderRadius: '10px 0 0 10px',
          borderRight: '1px solid rgba(207, 193, 127, 0.3)'
        }}
      >
        {/* Menu Icon (drag handle) */}
        <div
          onMouseDown={handleMouseDown}
          style={{
            width: '40px',
            height: '40px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            color: '#8b7355',
            cursor: 'grab',
            marginBottom: '8px',
            borderBottom: '1px solid rgba(207, 193, 127, 0.4)'
          }}
          title="Drag to move"
        >
          <i className="bi bi-grip-vertical" style={{ fontSize: '1.2rem' }}></i>
        </div>

        {/* Slides Icon */}
        <button
          className="icon-button"
          onClick={() => togglePanel('slides')}
          onMouseEnter={() => setTooltipText('Manage slides and tiles')}
          onMouseLeave={() => setTooltipText('')}
          style={{
            width: '40px',
            height: '40px',
            backgroundColor: openPanels.includes('slides') ? 'rgba(207, 193, 127, 0.6)' : 'transparent',
            border: 'none',
            borderRadius: '8px',
            color: openPanels.includes('slides') ? '#5c4a2a' : '#8b7355',
            fontSize: '1.1rem',
            cursor: 'pointer',
            marginBottom: '6px',
            transition: 'all 0.2s'
          }}
          title="Slides"
        >
          <i className="bi bi-file-earmark-easel"></i>
        </button>

        {/* Annotations Icon */}
        <button
          className="icon-button"
          onClick={() => togglePanel('annotations')}
          onMouseEnter={() => setTooltipText('Add text and arrows')}
          onMouseLeave={() => setTooltipText('')}
          style={{
            width: '40px',
            height: '40px',
            backgroundColor: openPanels.includes('annotations') ? 'rgba(207, 193, 127, 0.6)' : 'transparent',
            border: 'none',
            borderRadius: '8px',
            color: openPanels.includes('annotations') ? '#5c4a2a' : '#8b7355',
            fontSize: '1.1rem',
            cursor: 'pointer',
            marginBottom: '6px',
            transition: 'all 0.2s'
          }}
          title="Annotations"
        >
          <i className="bi bi-chat-left-text"></i>
        </button>

        {/* Settings Icon */}
        <button
          className="icon-button"
          onClick={() => togglePanel('settings')}
          onMouseEnter={() => setTooltipText('Save and export')}
          onMouseLeave={() => setTooltipText('')}
          style={{
            width: '40px',
            height: '40px',
            backgroundColor: openPanels.includes('settings') ? 'rgba(207, 193, 127, 0.6)' : 'transparent',
            border: 'none',
            borderRadius: '8px',
            color: openPanels.includes('settings') ? '#5c4a2a' : '#8b7355',
            fontSize: '1.1rem',
            cursor: 'pointer',
            marginBottom: '6px',
            transition: 'all 0.2s'
          }}
          title="Settings"
        >
          <i className="bi bi-gear"></i>
        </button>
      </div>

      {/* Content Area */}
      <div
        className="panel-content-area"
        style={{
          flex: 1,
          display: 'flex',
          flexDirection: 'column',
          overflow: 'hidden'
        }}
      >
        {/* Header */}
        <div
          onMouseDown={handleMouseDown}
          style={{
            padding: '12px 16px',
            backgroundColor: 'rgba(207, 193, 127, 0.2)',
            color: '#5c4a2a',
            cursor: 'grab',
            display: 'flex',
            justifyContent: 'space-between',
            alignItems: 'center',
            userSelect: 'none',
            borderRadius: '0 10px 0 0',
            borderBottom: '1px solid rgba(207, 193, 127, 0.3)'
          }}
        >
          <strong style={{ fontSize: '0.9rem' }}>DEMO BUILDER</strong>
          <div className="d-flex gap-1">
            <button
              className="btn btn-sm btn-link p-0"
              onClick={() => setIsMinimized(!isMinimized)}
              title={isMinimized ? 'Expand' : 'Minimize'}
              style={{ width: '24px', height: '24px', color: '#8b7355' }}
            >
              <i className={`bi bi-${isMinimized ? 'dash' : 'chevron-up'}`}></i>
            </button>
            <button
              className="btn btn-sm btn-link p-0"
              onClick={toggleFloatingPanel}
              title="Close panel"
              style={{ width: '24px', height: '24px', color: '#8b7355' }}
            >
              <i className="bi bi-x-lg"></i>
            </button>
          </div>
        </div>

        {/* Panels Container */}
        {!isMinimized && (
          <>
            <div
              style={{
                flex: 1,
                overflowY: 'auto',
                display: 'flex',
                flexDirection: 'column'
              }}
            >
              {openPanels.length === 0 && (
                <div
                  style={{
                    padding: '40px 20px',
                    textAlign: 'center',
                    color: '#a89860'
                  }}
                >
                  <i className="bi bi-arrow-left" style={{ fontSize: '2rem', marginBottom: '12px', display: 'block', opacity: 0.6 }}></i>
                  <div style={{ fontSize: '0.9rem' }}>Click an icon to open a panel</div>
                </div>
              )}

              {openPanels.includes('slides') && (
                <SlidesPanel
                  demo={demo}
                  currentSlideIndex={currentSlideIndex}
                  currentSlide={currentSlide}
                  setCurrentSlideIndex={setCurrentSlideIndex}
                  updateSlide={updateSlide}
                  deleteSlide={deleteSlide}
                  addSlide={addSlide}
                />
              )}

              {openPanels.includes('annotations') && (
                <AnnotationsPanel
                  currentSlide={currentSlide}
                  currentSlideIndex={currentSlideIndex}
                  updateSlide={updateSlide}
                  updateAnnotation={updateAnnotation}
                  deleteAnnotation={deleteAnnotation}
                  addAnnotation={addAnnotation}
                  arrowModeAnnotationId={arrowModeAnnotationId}
                  setArrowModeAnnotationId={setArrowModeAnnotationId}
                />
              )}

              {openPanels.includes('settings') && (
                <SettingsPanel
                  demo={demo}
                  updateMetadata={updateMetadata}
                  handleSaveDemo={handleSaveDemo}
                  handlePreview={handlePreview}
                  exitBuilder={exitBuilder}
                />
              )}
            </div>

            {/* Tooltip Bar */}
            <div
              style={{
                padding: '6px 12px',
                backgroundColor: 'rgba(207, 193, 127, 0.12)',
                borderTop: '1px solid rgba(207, 193, 127, 0.3)',
                fontSize: '0.7rem',
                color: '#8b7355',
                minHeight: '26px',
                display: 'flex',
                alignItems: 'center',
                whiteSpace: 'nowrap',
                overflow: 'hidden',
                textOverflow: 'ellipsis'
              }}
            >
              {tooltipText}
            </div>
          </>
        )}
      </div>
    </div>
  );
};

// Slides Panel Component
const SlidesPanel = ({ demo, currentSlideIndex, currentSlide, setCurrentSlideIndex, updateSlide, deleteSlide, addSlide }) => {
  // Available tiles for E/M Analytics
  const AVAILABLE_TILES = [
    { id: 'em_summary', name: 'E/M Summary' },
    { id: 'em_specialty_list', name: 'Specialty Breakdown' },
    { id: 'em_provider_list', name: 'Provider Breakdown' },
    { id: 'em_explorer', name: 'E/M Explorer' }
  ];

  const isTileSelected = (tileId) => {
    return currentSlide.tiles.some(t => t.id === tileId);
  };

  const handleTileToggle = (tileId) => {
    const isCurrentlySelected = isTileSelected(tileId);
    
    if (isCurrentlySelected) {
      // Remove tile
      updateSlide(currentSlideIndex, {
        tiles: currentSlide.tiles.filter(t => t.id !== tileId)
      });
    } else {
      // Add tile with default layout from the current layout
      const defaultLayouts = {
        'em_summary': { x: 0, y: 0, w: 4, h: 9 },
        'em_specialty_list': { x: 4, y: 0, w: 3, h: 9 },
        'em_provider_list': { x: 0, y: 9, w: 7, h: 8 },
        'em_explorer': { x: 7, y: 0, w: 5, h: 17 }
      };
      
      updateSlide(currentSlideIndex, {
        tiles: [...currentSlide.tiles, { 
          id: tileId,
          layout: defaultLayouts[tileId] || { x: 0, y: 0, w: 6, h: 10 }
        }]
      });
    }
  };

  return (
    <div style={{ borderBottom: '1px solid rgba(207, 193, 127, 0.3)' }}>
      {/* Panel Header */}
      <div
        style={{
          padding: '10px 16px',
          backgroundColor: 'rgba(207, 193, 127, 0.6)',
          fontWeight: '600',
          fontSize: '0.8rem',
          color: '#5c4a2a'
        }}
      >
        SLIDES
      </div>

      <div style={{ padding: '16px' }}>
        {/* All Slides List */}
        <div className="d-flex flex-column gap-2 mb-3">
          {demo.slides.map((slide, index) => {
            const isActive = index === currentSlideIndex;
            return (
              <div
                key={index}
                style={{
                  padding: '12px',
                  backgroundColor: isActive ? '#f0e6ff' : '#f8f9fa',
                  border: `2px solid ${isActive ? 'var(--cmx-purple)' : '#dee2e6'}`,
                  borderRadius: '8px',
                  cursor: 'pointer'
                }}
                onClick={() => setCurrentSlideIndex(index)}
              >
                <div className="d-flex align-items-start justify-content-between mb-2">
                  <div className="d-flex align-items-center gap-2">
                    <div
                      style={{
                        width: '10px',
                        height: '10px',
                        borderRadius: '50%',
                        backgroundColor: isActive ? 'var(--cmx-purple)' : '#999'
                      }}
                    />
                    <input
                      type="text"
                      value={slide.title}
                      onChange={(e) => {
                        e.stopPropagation();
                        updateSlide(index, { title: e.target.value });
                      }}
                      onClick={(e) => e.stopPropagation()}
                      style={{
                        border: 'none',
                        backgroundColor: 'transparent',
                        fontWeight: '600',
                        fontSize: '0.9rem',
                        width: '100%'
                      }}
                      placeholder="Slide title..."
                    />
                  </div>
                  <div className="dropdown">
                    <button
                      className="btn btn-sm btn-link p-0 text-dark"
                      onClick={(e) => e.stopPropagation()}
                      data-bs-toggle="dropdown"
                      style={{ fontSize: '1.2rem' }}
                    >
                      ⋮
                    </button>
                    <ul className="dropdown-menu dropdown-menu-end">
                      <li>
                        <button
                          className="dropdown-item"
                          onClick={(e) => {
                            e.stopPropagation();
                            if (confirm(`Delete slide ${index + 1}?`)) {
                              deleteSlide(index);
                            }
                          }}
                        >
                          <i className="bi bi-trash me-2"></i>Delete
                        </button>
                      </li>
                    </ul>
                  </div>
                </div>

                {/* Tile checkboxes */}
                <div className="d-flex flex-wrap gap-2">
                  {AVAILABLE_TILES.map(tile => {
                    const isSelected = slide.tiles.some(t => t.id === tile.id);
                    return (
                      <label
                        key={tile.id}
                        className="form-check-label"
                        style={{
                          fontSize: '0.75rem',
                          cursor: 'pointer',
                          display: 'flex',
                          alignItems: 'center',
                          gap: '4px'
                        }}
                        onClick={(e) => e.stopPropagation()}
                      >
                        <input
                          type="checkbox"
                          className="form-check-input"
                          style={{ margin: 0 }}
                          checked={isSelected}
                          onChange={() => {
                            if (isSelected) {
                              updateSlide(index, {
                                tiles: slide.tiles.filter(t => t.id !== tile.id)
                              });
                            } else {
                              const defaultLayouts = {
                                'em_summary': { x: 0, y: 0, w: 4, h: 9 },
                                'em_specialty_list': { x: 4, y: 0, w: 3, h: 9 },
                                'em_provider_list': { x: 0, y: 9, w: 7, h: 8 },
                                'em_explorer': { x: 7, y: 0, w: 5, h: 17 }
                              };
                              updateSlide(index, {
                                tiles: [...slide.tiles, {
                                  id: tile.id,
                                  layout: defaultLayouts[tile.id] || { x: 0, y: 0, w: 6, h: 10 }
                                }]
                              });
                            }
                          }}
                        />
                        {tile.name.split(' ')[0]}
                      </label>
                    );
                  })}
                </div>
              </div>
            );
          })}
        </div>

        {/* Add Slide Button */}
        <button
          className="btn btn-sm btn-outline-primary w-100"
          onClick={addSlide}
        >
          <i className="bi bi-plus-lg me-1"></i>
          Add Slide
        </button>
      </div>
    </div>
  );
};

// Annotations Panel Component
const AnnotationsPanel = ({ currentSlide, currentSlideIndex, updateSlide, updateAnnotation, deleteAnnotation, addAnnotation, arrowModeAnnotationId, setArrowModeAnnotationId }) => {
  const [editingId, setEditingId] = useState(null);

  if (!currentSlide) return null;

  const handleReorder = (fromIndex, toIndex) => {
    const newAnnotations = [...currentSlide.annotations];
    const [moved] = newAnnotations.splice(fromIndex, 1);
    newAnnotations.splice(toIndex, 0, moved);
    updateSlide(currentSlideIndex, { annotations: newAnnotations });
  };

  const handleAddAnnotation = () => {
    const id = addAnnotation({
      type: 'text',
      position: { x: 50, y: 50 },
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
    setEditingId(id);
  };

  return (
    <div style={{ borderBottom: '1px solid rgba(207, 193, 127, 0.3)' }}>
      {/* Panel Header */}
      <div
        style={{
          padding: '10px 16px',
          backgroundColor: 'rgba(207, 193, 127, 0.6)',
          fontWeight: '600',
          fontSize: '0.8rem',
          color: '#5c4a2a',
          display: 'flex',
          justifyContent: 'space-between',
          alignItems: 'center'
        }}
      >
        <span>ANNOTATIONS</span>
        <button
          className="btn btn-sm"
          onClick={handleAddAnnotation}
          style={{
            padding: '2px 8px',
            fontSize: '0.7rem',
            backgroundColor: '#5c4a2a',
            color: 'white',
            border: 'none',
            borderRadius: '4px'
          }}
        >
          <i className="bi bi-plus-lg me-1"></i>
          Add
        </button>
      </div>

      <div style={{ padding: '12px' }}>
        {/* Current slide indicator */}
        <div
          style={{
            padding: '6px 10px',
            backgroundColor: 'rgba(207, 193, 127, 0.15)',
            border: '1px solid rgba(207, 193, 127, 0.3)',
            borderRadius: '6px',
            fontSize: '0.75rem',
            marginBottom: '12px',
            color: '#5c4a2a'
          }}
        >
          <strong>Slide {currentSlideIndex + 1}:</strong> {currentSlide.title || 'Untitled'}
        </div>

        {/* Annotations List */}
        {currentSlide.annotations.length === 0 ? (
          <div className="text-center text-muted py-4" style={{ fontSize: '0.8rem' }}>
            <i className="bi bi-chat-left-text" style={{ fontSize: '2.5rem', display: 'block', marginBottom: '10px', opacity: 0.2 }}></i>
            <div>No annotations yet</div>
            <div className="small mt-1" style={{ fontSize: '0.7rem' }}>Click "Add" to create one</div>
          </div>
        ) : (
          <div className="d-flex flex-column gap-2 mb-3">
            {currentSlide.annotations.map((annotation, index) => (
              <AnnotationEditCard
                key={annotation.id}
                annotation={annotation}
                index={index}
                isEditing={editingId === annotation.id}
                isArrowMode={arrowModeAnnotationId === annotation.id}
                onEdit={() => setEditingId(annotation.id)}
                onCloseEdit={() => setEditingId(null)}
                onUpdate={(updates) => updateAnnotation(annotation.id, updates)}
                onDelete={() => deleteAnnotation(annotation.id)}
                onMoveUp={index > 0 ? () => handleReorder(index, index - 1) : null}
                onMoveDown={index < currentSlide.annotations.length - 1 ? () => handleReorder(index, index + 1) : null}
                onToggleArrow={() => setArrowModeAnnotationId(arrowModeAnnotationId === annotation.id ? null : annotation.id)}
              />
            ))}
          </div>
        )}

        {/* Show All Toggle */}
        {currentSlide.annotations.length > 1 && (
          <div className="form-check" style={{ fontSize: '0.75rem', marginTop: '12px' }}>
            <input
              className="form-check-input"
              type="checkbox"
              id="showAllAnnotations"
              checked={currentSlide.showAllAnnotations || false}
              onChange={(e) => updateSlide(currentSlideIndex, {
                showAllAnnotations: e.target.checked
              })}
            />
            <label className="form-check-label" htmlFor="showAllAnnotations">
              Show all at once (not sequential)
            </label>
          </div>
        )}
      </div>
    </div>
  );
};

// Individual Annotation Edit Card
const AnnotationEditCard = ({
  annotation,
  index,
  isEditing,
  isArrowMode,
  onEdit,
  onCloseEdit,
  onUpdate,
  onDelete,
  onMoveUp,
  onMoveDown,
  onToggleArrow
}) => {
  const [text, setText] = useState(annotation.text);

  const hasArrow = !!annotation.target && (
    (typeof annotation.target === 'object' && annotation.target.x !== undefined) || 
    typeof annotation.target === 'string'
  );

  return (
    <div
      style={{
        border: `1px solid ${isEditing ? 'var(--cmx-purple)' : 'var(--line)'}`,
        borderRadius: 'var(--radius)',
        backgroundColor: isEditing ? 'rgba(151, 61, 218, 0.03)' : 'white',
        overflow: 'hidden'
      }}
    >
      {/* Header */}
      <div
        style={{
          padding: '8px 10px',
          backgroundColor: isEditing ? 'var(--chip)' : 'white',
          borderBottom: isEditing ? '1px solid var(--line)' : 'none',
          display: 'flex',
          alignItems: 'center',
          gap: '8px'
        }}
      >
        <span
          style={{
            minWidth: '20px',
            height: '20px',
            borderRadius: '50%',
            backgroundColor: 'var(--cmx-purple)',
            color: 'white',
            fontSize: '0.7rem',
            fontWeight: '600',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center'
          }}
        >
          {index + 1}
        </span>
        <div className="flex-grow-1" style={{ fontSize: '0.8rem', fontWeight: '500', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
          {annotation.text}
        </div>
        {hasArrow && <i className="bi bi-arrow-right-circle" style={{ color: 'var(--cmx-purple)', fontSize: '0.9rem' }} title="Has arrow"></i>}
        {!isEditing && (
          <button
            className="btn btn-sm btn-link p-0"
            onClick={onEdit}
            style={{ fontSize: '0.9rem', color: '#6c757d' }}
            title="Edit"
          >
            <i className="bi bi-pencil"></i>
          </button>
        )}
        {isEditing && (
          <button
            className="btn btn-sm btn-link p-0"
            onClick={onCloseEdit}
            style={{ fontSize: '0.9rem', color: '#6c757d' }}
            title="Close"
          >
            <i className="bi bi-x-lg"></i>
          </button>
        )}
      </div>

      {/* Edit Area */}
      {isEditing && (
        <div style={{ padding: '10px' }}>
          {/* Text Input */}
          <div className="mb-2">
            <label className="form-label" style={{ fontSize: '0.7rem', fontWeight: '600', marginBottom: '4px' }}>Text</label>
            <textarea
              className="form-control form-control-sm"
              value={text}
              onChange={(e) => {
                setText(e.target.value);
                onUpdate({ text: e.target.value });
              }}
              rows="2"
              style={{ fontSize: '0.8rem' }}
            />
          </div>

          {/* Arrow Section */}
          <div className="mb-2">
            <label className="form-label" style={{ fontSize: '0.7rem', fontWeight: '600', marginBottom: '4px' }}>Arrow</label>
            {!hasArrow ? (
              <button
                className="btn btn-sm btn-outline-secondary w-100"
                onClick={onToggleArrow}
                style={{
                  fontSize: '0.75rem',
                  padding: '4px 8px',
                  borderColor: isArrowMode ? 'var(--cmx-gold)' : '#dee2e6',
                  backgroundColor: isArrowMode ? 'rgba(207, 193, 127, 0.15)' : 'white',
                  color: isArrowMode ? '#8b7355' : '#666',
                  fontWeight: isArrowMode ? '600' : 'normal'
                }}
              >
                <i className="bi bi-arrow-right-circle me-1"></i>
                {isArrowMode ? 'Click connection dot on text above' : 'Add Arrow'}
              </button>
            ) : (
              <div
                style={{
                  padding: '6px 8px',
                  backgroundColor: 'rgba(16, 185, 129, 0.08)',
                  border: '1px solid rgba(16, 185, 129, 0.2)',
                  borderRadius: '4px',
                  fontSize: '0.75rem',
                  display: 'flex',
                  justifyContent: 'space-between',
                  alignItems: 'center'
                }}
              >
                <span>
                  <i className="bi bi-check-circle me-1" style={{ color: '#10b981' }}></i>
                  Arrow connected
                </span>
                <button
                  className="btn btn-sm btn-link p-0 text-danger"
                  onClick={() => onUpdate({ target: null, connectionPoint: null })}
                  style={{ fontSize: '0.8rem' }}
                  title="Remove arrow"
                >
                  <i className="bi bi-x-lg"></i>
                </button>
              </div>
            )}
          </div>

          {/* Font Size */}
          <div className="mb-2">
            <label className="form-label" style={{ fontSize: '0.7rem', fontWeight: '600', marginBottom: '4px' }}>
              Font Size: {annotation.style.fontSize}
            </label>
            <input
              type="range"
              className="form-range"
              min="12"
              max="28"
              value={parseInt(annotation.style.fontSize)}
              onChange={(e) => onUpdate({
                style: { ...annotation.style, fontSize: `${e.target.value}px` }
              })}
              style={{ height: '4px' }}
            />
          </div>

          {/* Background Color */}
          <div className="mb-2">
            <label className="form-label" style={{ fontSize: '0.7rem', fontWeight: '600', marginBottom: '4px' }}>Color</label>
            <div className="d-flex gap-2">
              {[
                { color: 'rgba(123, 31, 162, 0.95)', label: 'Purple' },
                { color: 'rgba(0, 0, 0, 0.85)', label: 'Black' },
                { color: 'rgba(207, 193, 127, 0.95)', label: 'Gold' },
                { color: 'rgba(254, 110, 78, 0.95)', label: 'Coral' },
              ].map(({ color, label }) => (
                <button
                  key={color}
                  className="btn btn-sm"
                  style={{
                    backgroundColor: color,
                    width: '32px',
                    height: '32px',
                    padding: 0,
                    border: annotation.style.backgroundColor === color ? '3px solid var(--cmx-purple)' : '1px solid #dee2e6',
                    borderRadius: '6px'
                  }}
                  onClick={() => onUpdate({
                    style: { ...annotation.style, backgroundColor: color }
                  })}
                  title={label}
                />
              ))}
            </div>
          </div>

          {/* Actions Row */}
          <div className="d-flex gap-2 mt-3">
            {onMoveUp && (
              <button
                className="btn btn-sm btn-outline-secondary"
                onClick={onMoveUp}
                title="Move up"
                style={{ fontSize: '0.75rem', flex: 1 }}
              >
                <i className="bi bi-arrow-up"></i>
              </button>
            )}
            {onMoveDown && (
              <button
                className="btn btn-sm btn-outline-secondary"
                onClick={onMoveDown}
                title="Move down"
                style={{ fontSize: '0.75rem', flex: 1 }}
              >
                <i className="bi bi-arrow-down"></i>
              </button>
            )}
            <button
              className="btn btn-sm btn-danger"
              onClick={() => {
                if (confirm('Delete this annotation?')) {
                  onDelete();
                }
              }}
              style={{ fontSize: '0.75rem', flex: 1 }}
            >
              <i className="bi bi-trash"></i>
            </button>
          </div>
        </div>
      )}
    </div>
  );
};

// Settings Panel Component
const SettingsPanel = ({ demo, updateMetadata, handleSaveDemo, handlePreview, exitBuilder }) => {
  return (
    <div style={{ borderBottom: '1px solid rgba(207, 193, 127, 0.3)' }}>
      {/* Panel Header */}
      <div
        style={{
          padding: '10px 16px',
          backgroundColor: 'rgba(207, 193, 127, 0.6)',
          fontWeight: '600',
          fontSize: '0.8rem',
          color: '#5c4a2a'
        }}
      >
        SETTINGS
      </div>

      <div style={{ padding: '16px' }}>
        <div className="mb-3">
          <label className="form-label small mb-1">Demo Name *</label>
          <input
            type="text"
            className="form-control form-control-sm"
            value={demo.name}
            onChange={(e) => updateMetadata({ name: e.target.value })}
            placeholder="My Demo"
          />
        </div>

        <div className="mb-3">
          <label className="form-label small mb-1">Description</label>
          <textarea
            className="form-control form-control-sm"
            value={demo.description}
            onChange={(e) => updateMetadata({ description: e.target.value })}
            rows="3"
            placeholder="Optional description..."
          />
        </div>

        <div className="mb-3">
          <div className="small text-muted mb-1">Module</div>
          <div className="fw-medium">{demo.module}</div>
        </div>

        <div className="form-check mb-3">
          <input
            className="form-check-input"
            type="checkbox"
            id="showNavHints"
            defaultChecked
          />
          <label className="form-check-label small" htmlFor="showNavHints">
            Show navigation hints during playback
          </label>
        </div>

        <hr className="my-3" />

        {/* Action Buttons */}
        <div className="d-flex flex-column gap-2">
          <button
            className="btn btn-sm"
            onClick={handleSaveDemo}
            style={{
              backgroundColor: 'var(--cmx-purple)',
              borderColor: 'var(--cmx-purple)',
              color: 'white',
              fontWeight: '500'
            }}
          >
            <i className="bi bi-floppy2-fill me-2"></i>
            Save Demo
          </button>

          <button
            className="btn btn-sm"
            onClick={handlePreview}
            style={{
              backgroundColor: 'rgba(207, 193, 127, 0.4)',
              borderColor: 'rgba(207, 193, 127, 0.6)',
              color: '#5c4a2a',
              fontWeight: '500'
            }}
          >
            <i className="bi bi-play-circle me-2"></i>
            Preview
          </button>

          <button
            className="btn btn-outline-secondary btn-sm"
            onClick={exitBuilder}
          >
            <i className="bi bi-box-arrow-right me-2"></i>
            Exit Builder
          </button>
        </div>

        <div className="small text-muted mt-3" style={{ fontSize: '0.7rem' }}>
          <div className="mb-1">Demo ID: <code>{demo.id}</code></div>
          <div>Slides: {demo.slides.length}</div>
        </div>
      </div>
    </div>
  );
};

export default FloatingBuilderPanel;
