/**
 * DataSourceModal - Modal for selecting data source (rule_id)
 * 
 * Displays available datasets with case counts and allows user to select one.
 * Styled to match RuleBrowseModal from coding-quality module.
 */

import React from 'react';
import { Modal, Spinner, ListGroup, Button } from 'react-bootstrap';
import { useValidationSources } from '../api/queries';

const DataSourceModal = ({ show, onHide, onSelect, currentSource }) => {
  const { data: sources = [], isLoading, error } = useValidationSources({ enabled: show });

  const handleSelect = (ruleId) => {
    onSelect(ruleId);
    onHide();
  };

  // Format rule_id for display (e.g., "CODING-QUALITY-CONSTITUTION-RADIOLOGY-V1" -> "Radiology V1")
  const formatSourceLabel = (ruleId) => {
    if (!ruleId) return 'Unknown';
    
    // Remove common prefix
    let label = ruleId.replace('CODING-QUALITY-CONSTITUTION-', '').replace('CODING-QUALITY-CONSTITUTION', '');
    
    if (!label || label === ruleId) {
      // It's the base constitution
      return 'General (All Service Lines)';
    }
    
    // Convert to title case and replace hyphens with spaces
    return label
      .split('-')
      .map(word => word.charAt(0).toUpperCase() + word.slice(1).toLowerCase())
      .join(' ');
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
          Select Data Source
        </Modal.Title>
      </Modal.Header>

      <Modal.Body className="p-0">
        {/* Results List */}
        <div style={{ maxHeight: '400px', overflowY: 'auto' }}>
          {isLoading ? (
            <div className="p-5 text-center">
              <Spinner animation="border" variant="primary" />
              <div className="text-muted mt-2">Loading sources...</div>
            </div>
          ) : error ? (
            <div className="p-5 text-center text-danger">
              <i className="bi bi-exclamation-triangle mb-2 d-block" style={{ fontSize: '2rem' }}></i>
              <div>Failed to load sources</div>
            </div>
          ) : sources.length === 0 ? (
            <div className="p-5 text-center text-muted">
              <i className="bi bi-inbox mb-2 opacity-50 d-block" style={{ fontSize: '2rem' }}></i>
              <div>No data sources available</div>
            </div>
          ) : (
            <ListGroup variant="flush">
              {sources.map((source) => {
                const isSelected = source.rule_id === currentSource;
                return (
                  <ListGroup.Item
                    key={source.rule_id}
                    action
                    onClick={() => handleSelect(source.rule_id)}
                    className="py-2 px-3 border-0"
                    style={{ 
                      borderBottom: '1px solid #f0f0f0',
                      transition: 'background-color 0.15s ease',
                      backgroundColor: isSelected ? 'rgba(151, 61, 218, 0.04)' : 'transparent',
                      borderLeft: isSelected ? '3px solid #973DDA' : '3px solid transparent'
                    }}
                  >
                    {/* Row 1: Source label + Case Count */}
                    <div className="d-flex align-items-center justify-content-between mb-1">
                      <div className="d-flex align-items-center gap-2">
                        {isSelected && (
                          <i className="bi bi-check-circle-fill" style={{ fontSize: '0.8rem', color: '#973DDA' }}></i>
                        )}
                        <span style={{ fontSize: '0.85rem', fontWeight: isSelected ? 600 : 500, color: '#212529' }}>
                          {formatSourceLabel(source.rule_id)}
                        </span>
                      </div>
                      <div className="d-flex align-items-center gap-2">
                        <span style={{ fontSize: '0.9rem', fontWeight: 600, color: '#973DDA' }}>
                          {source.case_count?.toLocaleString()}
                        </span>
                        <span className="text-muted" style={{ fontSize: '0.6rem' }}>cases</span>
                      </div>
                    </div>

                    {/* Row 2: Rule ID */}
                    <div className="text-muted" style={{ fontSize: '0.7rem' }}>
                      {source.rule_id}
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
          Select a dataset to load its cases for validation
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

export default DataSourceModal;
