/**
 * EMDataSourceModal - Modal for selecting E/M data source (health system)
 * 
 * Allows user to select between available health systems (HFHS, MGB, etc.)
 */

import React from 'react';
import { Modal, Spinner, ListGroup, Button } from 'react-bootstrap';
import { useEMDataSources } from '../api/queries';

// Health system display config
const HEALTH_SYSTEM_CONFIG = {
  'HFHS': {
    name: 'Henry Ford Health System',
    shortName: 'HFHS',
    description: 'CMX internal data (BedsidePro)',
    icon: 'bi-hospital',
  },
  'MGB': {
    name: 'Mass General Brigham',
    shortName: 'MGB',
    description: 'Historical Epic data dump',
    icon: 'bi-building',
  },
};

const EMDataSourceModal = ({ show, onHide, onSelect, currentSource }) => {
  const { data: sources = [], isLoading, error } = useEMDataSources({ enabled: show });

  const handleSelect = (healthSystem) => {
    onSelect(healthSystem);
    onHide();
  };

  // Get display info for a health system
  const getSourceInfo = (healthSystem) => {
    return HEALTH_SYSTEM_CONFIG[healthSystem] || {
      name: healthSystem,
      shortName: healthSystem,
      description: 'Unknown data source',
      icon: 'bi-database',
    };
  };

  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      centered
      contentClassName="border"
      style={{ '--bs-modal-border-radius': '8px' }}
    >
      <Modal.Header 
        closeButton 
        style={{ 
          height: '42px', 
          minHeight: '42px', 
          padding: '0 12px',
          backgroundColor: 'rgba(151, 61, 218, 0.06)',
          borderBottom: '1px solid rgba(151, 61, 218, 0.15)'
        }}
      >
        <Modal.Title 
          style={{ fontSize: '0.9rem', fontWeight: 600, color: '#212529' }}
        >
          <i className="bi bi-folder2-open me-2" style={{ color: '#973DDA' }}></i>
          Select Data Source
        </Modal.Title>
      </Modal.Header>

      <Modal.Body className="p-0">
        <div style={{ maxHeight: '400px', overflowY: 'auto' }}>
          {isLoading ? (
            <div className="p-5 text-center">
              <Spinner animation="border" style={{ color: '#973DDA' }} />
              <div className="text-muted mt-2">Loading available sources...</div>
            </div>
          ) : error ? (
            <div className="p-5 text-center text-danger">
              <i className="bi bi-exclamation-triangle mb-2 d-block" style={{ fontSize: '2rem' }}></i>
              <div>Failed to load data sources</div>
            </div>
          ) : sources.length === 0 ? (
            <div className="p-5 text-center text-muted">
              <i className="bi bi-inbox mb-2 opacity-50 d-block" style={{ fontSize: '2rem' }}></i>
              <div>No data sources available</div>
            </div>
          ) : (
            <ListGroup variant="flush">
              {sources.map((source) => {
                const isSelected = source.health_system === currentSource;
                const info = getSourceInfo(source.health_system);
                
                return (
                  <ListGroup.Item
                    key={source.health_system}
                    action
                    onClick={() => handleSelect(source.health_system)}
                    className="py-3 px-3 border-0"
                    style={{ 
                      borderBottom: '1px solid #f0f0f0',
                      transition: 'background-color 0.15s ease',
                      backgroundColor: isSelected ? 'rgba(151, 61, 218, 0.04)' : 'transparent',
                      borderLeft: isSelected ? '3px solid #973DDA' : '3px solid transparent'
                    }}
                  >
                    {/* Row 1: Name + Provider Count */}
                    <div className="d-flex align-items-center justify-content-between mb-1">
                      <div className="d-flex align-items-center gap-2">
                        <i className={`${info.icon}`} style={{ color: isSelected ? '#973DDA' : '#6c757d', fontSize: '1.1rem' }}></i>
                        {isSelected && (
                          <i className="bi bi-check-circle-fill" style={{ fontSize: '0.8rem', color: '#973DDA' }}></i>
                        )}
                        <span style={{ fontSize: '0.9rem', fontWeight: isSelected ? 600 : 500, color: '#212529' }}>
                          {info.name}
                        </span>
                      </div>
                      <div className="d-flex align-items-center gap-2">
                        <span style={{ fontSize: '0.9rem', fontWeight: 600, color: '#973DDA' }}>
                          {source.provider_count?.toLocaleString() || '—'}
                        </span>
                        <span className="text-muted" style={{ fontSize: '0.6rem' }}>providers</span>
                      </div>
                    </div>

                    {/* Row 2: Description + Case Count */}
                    <div className="d-flex justify-content-between align-items-center">
                      <div className="text-muted" style={{ fontSize: '0.75rem' }}>
                        {info.description}
                      </div>
                      <div className="text-muted" style={{ fontSize: '0.7rem' }}>
                        {source.case_count?.toLocaleString() || '—'} cases
                      </div>
                    </div>
                  </ListGroup.Item>
                );
              })}
            </ListGroup>
          )}
        </div>
      </Modal.Body>

      <Modal.Footer className="border-top py-2" style={{ backgroundColor: '#fff' }}>
        <div className="text-muted" style={{ fontSize: '0.75rem' }}>
          Select a health system to load E/M billing patterns
        </div>
        <Button 
          variant="outline-secondary" 
          size="sm" 
          onClick={onHide}
          style={{ fontSize: '0.8rem' }}
        >
          Close
        </Button>
      </Modal.Footer>
    </Modal>
  );
};

export default EMDataSourceModal;

