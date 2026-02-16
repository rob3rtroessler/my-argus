// Demo Manager Modal - Select, create, and manage demos for a module
import React, { useState, useEffect } from 'react';
import { Modal, Button } from 'react-bootstrap';
import { getAvailableDemos, DEFAULT_DEMO_ID } from '../utils/demoLoader';

const DemoManagerModal = ({ show, onHide, module, onPlayDemo, onCreateDemo, onEditDemo }) => {
  const [assignedDemoId, setAssignedDemoId] = useState(DEFAULT_DEMO_ID);
  const [availableDemos, setAvailableDemos] = useState([]);

  // Load available demos (from files + localStorage)
  useEffect(() => {
    // Only load when modal is shown
    if (!show) return;
    
    const fileDemos = getAvailableDemos();
    
    // Load demos from localStorage
    const localStorageDemos = [];
    try {
      const demosIndex = JSON.parse(localStorage.getItem('demos-index') || '[]');
      demosIndex.forEach(indexEntry => {
        if (indexEntry.module === module) {
          const demoData = localStorage.getItem(indexEntry.storageKey);
          if (demoData) {
            const demo = JSON.parse(demoData);
            localStorageDemos.push({
              ...demo,
              source: 'localStorage'
            });
          }
        }
      });
    } catch (err) {
      console.error('Failed to load localStorage demos:', err);
    }
    
    // Combine file demos and localStorage demos
    const allDemos = [...fileDemos, ...localStorageDemos];
    const moduleDemos = allDemos.filter(d => d.module === module);
    setAvailableDemos(moduleDemos);
  }, [module, show]);

  // Load assigned demo from localStorage (default to system default if not set)
  useEffect(() => {
    if (!module) return;
    try {
      const assigned = localStorage.getItem(`demo-assigned-${module}`);
      setAssignedDemoId(assigned || DEFAULT_DEMO_ID);
    } catch {
      setAssignedDemoId(DEFAULT_DEMO_ID);
    }
  }, [module, show]);

  // Handle demo selection
  const handleSelectDemo = (demoId) => {
    setAssignedDemoId(demoId);
    try {
      localStorage.setItem(`demo-assigned-${module}`, demoId);
    } catch (err) {
      console.error('Failed to save demo assignment:', err);
    }
  };

  // Handle test/play demo
  const handleTestDemo = (demoId) => {
    onPlayDemo(demoId);
    onHide();
  };

  // Handle delete demo (only for localStorage demos)
  const handleDeleteDemo = (demo) => {
    if (demo.source !== 'localStorage') {
      alert('Only custom demos can be deleted.');
      return;
    }

    if (!confirm(`Are you sure you want to delete "${demo.name}"?\n\nThis action cannot be undone.`)) {
      return;
    }

    try {
      // Remove from localStorage
      const storageKey = `demo-${demo.module}-${demo.id}`;
      localStorage.removeItem(storageKey);
      
      // Remove from demos index
      const demosIndex = JSON.parse(localStorage.getItem('demos-index') || '[]');
      const updatedIndex = demosIndex.filter(d => d.id !== demo.id);
      localStorage.setItem('demos-index', JSON.stringify(updatedIndex));
      
      // If this was the assigned demo, clear the assignment
      const assignedDemo = localStorage.getItem(`demo-assigned-${demo.module}`);
      if (assignedDemo === demo.id) {
        localStorage.removeItem(`demo-assigned-${demo.module}`);
        setAssignedDemoId(null);
      }
      
      // Refresh the available demos list
      setAvailableDemos(prev => prev.filter(d => d.id !== demo.id));
      
      alert(`Demo "${demo.name}" deleted successfully.`);
    } catch (err) {
      console.error('Failed to delete demo:', err);
      alert('Failed to delete demo.');
    }
  };

  return (
    <Modal show={show} onHide={onHide} centered size="md">
      <Modal.Header closeButton style={{ borderBottom: '2px solid var(--cmx-purple)' }}>
        <Modal.Title style={{ fontSize: '1rem' }}>
          <i className="bi bi-play-circle me-2" style={{ color: 'var(--cmx-purple)' }}></i>
          Demo Manager
        </Modal.Title>
      </Modal.Header>

      <Modal.Body>
        {/* Assigned Demo Section */}
        <div className="mb-4">
          <h6 className="text-uppercase small fw-bold text-muted mb-2" style={{ fontSize: '0.75rem' }}>
            Assigned Demo
          </h6>
          <div className="text-muted small mb-2">
            This demo will play when you click the <strong>Demo</strong> button
          </div>

          {availableDemos.length === 0 ? (
            <div className="alert alert-info mb-0">
              <i className="bi bi-info-circle me-2"></i>
              No demos available for this module yet. Create one to get started!
            </div>
          ) : (
            <div className="border rounded" style={{ maxHeight: '200px', overflowY: 'auto' }}>
              {availableDemos.map(demo => (
                <div
                  key={demo.id}
                  className="d-flex align-items-center justify-content-between p-2 border-bottom"
                  style={{ cursor: 'pointer' }}
                  onClick={() => handleSelectDemo(demo.id)}
                >
                  <div className="d-flex align-items-center flex-grow-1">
                    <input
                      type="radio"
                      name="assigned-demo"
                      checked={assignedDemoId === demo.id}
                      onChange={() => handleSelectDemo(demo.id)}
                      className="me-2"
                      style={{ cursor: 'pointer' }}
                    />
                    <div>
                      <div className="fw-medium" style={{ fontSize: '0.9rem' }}>
                        {demo.name}
                        {demo.source === 'localStorage' && (
                          <span className="badge bg-secondary ms-2" style={{ fontSize: '0.65rem' }}>
                            Custom
                          </span>
                        )}
                      </div>
                      {demo.description && (
                        <div className="text-muted small">{demo.description}</div>
                      )}
                    </div>
                  </div>
                  <div className="d-flex gap-2">
                    <button
                      className="btn btn-sm btn-outline-secondary"
                      onClick={(e) => {
                        e.stopPropagation();
                        onEditDemo(demo.id);
                        onHide();
                      }}
                      title="Edit this demo"
                    >
                      <i className="bi bi-pencil"></i>
                    </button>
                    <button
                      className="btn btn-sm btn-outline-primary"
                      onClick={(e) => {
                        e.stopPropagation();
                        handleTestDemo(demo.id);
                      }}
                      title="Test this demo"
                    >
                      <i className="bi bi-play-fill"></i>
                    </button>
                    {demo.source === 'localStorage' && (
                      <button
                        className="btn btn-sm btn-outline-danger"
                        onClick={(e) => {
                          e.stopPropagation();
                          handleDeleteDemo(demo);
                        }}
                        title="Delete this demo"
                      >
                        <i className="bi bi-trash"></i>
                      </button>
                    )}
                  </div>
                </div>
              ))}
            </div>
          )}
        </div>

        {/* Create New Demo Section */}
        <div>
          <h6 className="text-uppercase small fw-bold text-muted mb-2" style={{ fontSize: '0.75rem' }}>
            Create Demo
          </h6>
          <button
            className="btn btn-outline-primary w-100"
            onClick={() => {
              onCreateDemo();
              onHide();
            }}
            title="Open visual demo builder"
          >
            <i className="bi bi-plus-circle me-2"></i>
            Create New Demo
          </button>
          <div className="text-muted small mt-2">
            Opens the visual builder where you can create demos interactively
          </div>
        </div>
      </Modal.Body>

      <Modal.Footer>
        <Button variant="secondary" onClick={onHide}>
          Close
        </Button>
      </Modal.Footer>
    </Modal>
  );
};

export default DemoManagerModal;
