// Builder Topbar Controls - Integrated into main topbar
import React from 'react';
import { useDemoBuilder } from '../context/DemoBuilderContext';
import { useDemo } from '../context/DemoContext';

const BuilderTopbarControls = ({ onSave }) => {
  const { 
    demo, 
    currentSlideIndex, 
    exitBuilder, 
    addSlide,
    exportDemo,
    toggleFloatingPanel
  } = useDemoBuilder();
  
  const { startDemo, stopDemo } = useDemo();

  const handlePreview = () => {
    const demoData = exportDemo();
    if (demoData) {
      startDemo(demoData);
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

  const handleSave = () => {
    const demoData = exportDemo();
    if (demoData) {
      onSave(demoData);
    }
  };

  const handleExit = () => {
    if (confirm('Exit builder? Unsaved changes will be lost.')) {
      exitBuilder();
    }
  };

  if (!demo) return null;

  return (
    <div className="btn-group" role="group" style={{ borderRadius: '6px', overflow: 'hidden' }}>
      {/* Panel Toggle */}
      <button 
        className="user-button"
        onClick={toggleFloatingPanel}
        title="Toggle slide panel"
        style={{ 
          borderRadius: '6px 0 0 6px',
          borderRight: '1px solid rgba(0,0,0,0.1)'
        }}
      >
        <i className="bi bi-layout-sidebar"></i>
      </button>

      {/* Add Slide */}
      <button 
        className="user-button"
        onClick={addSlide}
        title="Add slide"
        style={{ 
          borderRadius: 0,
          borderRight: '1px solid rgba(0,0,0,0.1)'
        }}
      >
        <i className="bi bi-plus-circle"></i>
      </button>

      {/* Preview */}
      <button 
        className="user-button"
        onClick={handlePreview}
        title="Preview demo"
        style={{ 
          borderRadius: 0,
          borderRight: '1px solid rgba(0,0,0,0.1)'
        }}
      >
        <i className="bi bi-play-circle"></i>
      </button>

      {/* Export */}
      <button 
        className="user-button"
        onClick={handleExport}
        title="Download JSON"
        style={{ 
          borderRadius: 0,
          borderRight: '1px solid rgba(0,0,0,0.1)'
        }}
      >
        <i className="bi bi-download"></i>
      </button>

      {/* Save */}
      <button 
        className="user-button"
        onClick={handleSave}
        title="Save demo"
        style={{ 
          borderRadius: 0,
          borderRight: '1px solid rgba(0,0,0,0.1)',
          backgroundColor: 'rgba(123, 31, 162, 0.1)'
        }}
      >
        <i className="bi bi-floppy"></i>
      </button>

      {/* Exit */}
      <button 
        className="user-button"
        onClick={handleExit}
        title="Exit builder"
        style={{ 
          borderRadius: '0 6px 6px 0',
          color: '#dc3545'
        }}
      >
        <i className="bi bi-x-lg"></i>
      </button>
    </div>
  );
};

export default BuilderTopbarControls;
