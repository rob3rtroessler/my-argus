// Demo Builder Controls - Top bar for builder mode
import React, { useState } from 'react';
import { useDemoBuilder } from '../context/DemoBuilderContext';
import { useDemo } from '../context/DemoContext';

const DemoBuilderControls = ({ onSave }) => {
  const { 
    demo, 
    currentSlideIndex, 
    exitBuilder, 
    addSlide, 
    togglePreview,
    isPreviewing,
    exportDemo 
  } = useDemoBuilder();
  
  const { startDemo, stopDemo } = useDemo();

  const [showSaveModal, setShowSaveModal] = useState(false);

  const handleSave = () => {
    const demoData = exportDemo();
    if (demoData) {
      onSave(demoData);
    }
  };

  const handleExport = () => {
    const demoData = exportDemo();
    if (demoData) {
      const blob = new Blob([JSON.stringify(demoData, null, 2)], { type: 'application/json' });
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = `${demoData.id}.json`;
      a.click();
      URL.revokeObjectURL(url);
    }
  };

  if (!demo) return null;

  return (
    <div 
      className="d-flex align-items-center justify-content-between px-3 py-2 border-bottom"
      style={{ 
        backgroundColor: '#f8f9fa',
        borderBottom: '2px solid var(--cmx-purple)',
        position: 'sticky',
        top: 0,
        zIndex: 1000
      }}
    >
      {/* Left: Title and Info */}
      <div className="d-flex align-items-center gap-3">
        <div>
          <div className="d-flex align-items-center gap-2">
            <i className="bi bi-magic" style={{ color: 'var(--cmx-purple)', fontSize: '1.2rem' }}></i>
            <span className="fw-bold">Demo Builder</span>
          </div>
          <div className="text-muted small">
            {demo.name || 'Untitled Demo'} • Slide {currentSlideIndex + 1} of {demo.slides.length}
          </div>
        </div>
      </div>

      {/* Right: Action Buttons */}
      <div className="d-flex align-items-center gap-2">
        {/* Add Slide */}
        <button
          className="btn btn-sm btn-outline-secondary"
          onClick={addSlide}
          title="Add new slide"
        >
          <i className="bi bi-plus-circle me-1"></i>
          Add Slide
        </button>

        {/* Preview Toggle */}
        <button
          className="btn btn-sm btn-outline-primary"
          onClick={() => {
            if (isPreviewing) {
              stopDemo();
              togglePreview();
            } else {
              const demoData = exportDemo();
              if (demoData) {
                startDemo(demoData);
                togglePreview();
              }
            }
          }}
          title={isPreviewing ? 'Exit preview' : 'Preview demo'}
        >
          <i className={`bi bi-${isPreviewing ? 'pencil' : 'play-circle'} me-1`}></i>
          {isPreviewing ? 'Edit' : 'Preview'}
        </button>

        {/* Export JSON */}
        <button
          className="btn btn-sm btn-outline-secondary"
          onClick={handleExport}
          title="Download as JSON"
        >
          <i className="bi bi-download me-1"></i>
          Export
        </button>

        {/* Save */}
        <button
          className="btn btn-sm"
          onClick={handleSave}
          style={{ backgroundColor: 'var(--cmx-purple)', color: 'white' }}
          title="Save demo"
        >
          <i className="bi bi-floppy me-1"></i>
          Save
        </button>

        {/* Exit */}
        <button
          className="btn btn-sm btn-outline-danger"
          onClick={() => {
            if (confirm('Exit builder? Unsaved changes will be lost.')) {
              exitBuilder();
            }
          }}
          title="Exit builder"
        >
          <i className="bi bi-x-circle"></i>
        </button>
      </div>
    </div>
  );
};

export default DemoBuilderControls;
