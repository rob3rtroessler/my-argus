// Demo Builder Sidebar - Slide and tile management
import React, { useState } from 'react';
import { useDemoBuilder } from '../context/DemoBuilderContext';

const DemoBuilderSidebar = () => {
  const {
    demo,
    currentSlideIndex,
    currentSlide,
    setCurrentSlideIndex,
    updateSlide,
    deleteSlide,
    updateMetadata
  } = useDemoBuilder();

  const [showMetadata, setShowMetadata] = useState(false);

  if (!demo) return null;

  return (
    <div 
      className="border-end bg-light"
      style={{ 
        width: '300px',
        height: 'calc(100vh - 120px)',
        overflowY: 'auto',
        position: 'sticky',
        top: '60px'
      }}
    >
      {/* Demo Metadata Section */}
      <div className="p-3 border-bottom">
        <button
          className="btn btn-sm btn-link text-decoration-none p-0 w-100 text-start"
          onClick={() => setShowMetadata(!showMetadata)}
        >
          <div className="d-flex justify-content-between align-items-center">
            <span className="fw-bold">Demo Settings</span>
            <i className={`bi bi-chevron-${showMetadata ? 'up' : 'down'}`}></i>
          </div>
        </button>

        {showMetadata && (
          <div className="mt-2">
            <div className="mb-2">
              <label className="form-label small mb-1">Name</label>
              <input
                type="text"
                className="form-control form-control-sm"
                value={demo.name}
                onChange={(e) => updateMetadata({ name: e.target.value })}
                placeholder="Demo name"
              />
            </div>
            <div className="mb-2">
              <label className="form-label small mb-1">Description</label>
              <textarea
                className="form-control form-control-sm"
                value={demo.description}
                onChange={(e) => updateMetadata({ description: e.target.value })}
                placeholder="Brief description"
                rows="2"
              />
            </div>
            <div className="small text-muted">
              <div>Module: <strong>{demo.module}</strong></div>
              <div>ID: <code className="small">{demo.id}</code></div>
            </div>
          </div>
        )}
      </div>

      {/* Slides Section */}
      <div className="p-3 border-bottom">
        <div className="d-flex justify-content-between align-items-center mb-2">
          <span className="fw-bold small text-uppercase text-muted">Slides</span>
          <span className="badge bg-secondary">{demo.slides.length}</span>
        </div>

        <div className="d-flex flex-column gap-2">
          {demo.slides.map((slide, index) => (
            <div
              key={index}
              className={`card ${index === currentSlideIndex ? 'border-primary' : ''}`}
              style={{ cursor: 'pointer' }}
            >
              <div
                className="card-body p-2"
                onClick={() => setCurrentSlideIndex(index)}
              >
                <div className="d-flex justify-content-between align-items-start">
                  <div className="flex-grow-1">
                    <div className="fw-medium small">
                      {index + 1}. {slide.title}
                    </div>
                    <div className="text-muted" style={{ fontSize: '0.75rem' }}>
                      {slide.tiles.length} tiles • {slide.annotations.length} annotations
                    </div>
                  </div>
                  {demo.slides.length > 1 && (
                    <button
                      className="btn btn-sm btn-link text-danger p-0"
                      onClick={(e) => {
                        e.stopPropagation();
                        if (confirm(`Delete slide ${index + 1}?`)) {
                          deleteSlide(index);
                        }
                      }}
                      title="Delete slide"
                    >
                      <i className="bi bi-trash"></i>
                    </button>
                  )}
                </div>
              </div>
            </div>
          ))}
        </div>
      </div>

      {/* Current Slide Settings */}
      {currentSlide && (
        <div className="p-3">
          <div className="fw-bold small text-uppercase text-muted mb-2">
            Slide {currentSlideIndex + 1} Settings
          </div>

          <div className="mb-3">
            <label className="form-label small mb-1">Title</label>
            <input
              type="text"
              className="form-control form-control-sm"
              value={currentSlide.title}
              onChange={(e) => updateSlide(currentSlideIndex, { title: e.target.value })}
              placeholder="Slide title"
            />
          </div>

          <div className="mb-3">
            <label className="form-label small mb-1">
              Duration (seconds)
            </label>
            <input
              type="number"
              className="form-control form-control-sm"
              value={currentSlide.duration / 1000}
              onChange={(e) => updateSlide(currentSlideIndex, { 
                duration: Math.max(1, parseInt(e.target.value) || 5) * 1000 
              })}
              min="1"
              max="60"
            />
          </div>

          {/* Tile Instructions */}
          <div className="alert alert-info small mb-0">
            <i className="bi bi-info-circle me-1"></i>
            <strong>Click tiles</strong> in the dashboard to include them in this slide.
          </div>

          {/* Annotation Instructions */}
          <div className="alert alert-warning small mt-2 mb-0">
            <i className="bi bi-cursor me-1"></i>
            <strong>Click dashboard</strong> to add text annotations.
          </div>
        </div>
      )}
    </div>
  );
};

export default DemoBuilderSidebar;
