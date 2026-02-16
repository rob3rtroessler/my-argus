import React from 'react';
import { Form } from 'react-bootstrap';

const SlicerSettings = ({ config, onUpdate }) => {
  return (
    <div 
      className="bg-white p-3"
      style={{ 
        width: '240px',
        border: '1px solid #e9ecef',
        borderRadius: '6px',
      }}
    >
      {/* GROUPING Section */}
      <div className="mb-2">
        <div 
          className="text-uppercase fw-bold mb-2" 
          style={{ fontSize: '0.6rem', letterSpacing: '0.5px', color: '#973DDA' }}
        >
          Grouping
        </div>
        
        <Form.Group className="mb-2">
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Label Type
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.labelType}
            onChange={(e) => onUpdate('labelType', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            <option value="all">All Labels</option>
            <option value="icd">ICD Only</option>
            <option value="cpt">CPT Only</option>
            <option value="modifier">Modifier Only</option>
          </Form.Select>
        </Form.Group>

        <Form.Group>
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Group By (Y-Axis)
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.yAxis}
            onChange={(e) => onUpdate('yAxis', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            <option value="assessment">Assessment</option>
            <option value="code">Code</option>
            <option value="codeType">Code Type</option>
            <option value="severity">Severity</option>
          </Form.Select>
        </Form.Group>
      </div>

      <hr className="my-2" style={{ borderColor: '#e9ecef' }} />

      {/* APPEARANCE Section */}
      <div className="mb-2">
        <div 
          className="text-uppercase fw-bold mb-2" 
          style={{ fontSize: '0.6rem', letterSpacing: '0.5px', color: '#973DDA' }}
        >
          Appearance
        </div>

        <Form.Group className="mb-2">
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Stack & Color By
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.stackBy}
            onChange={(e) => onUpdate('stackBy', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            <option value="none">None</option>
            <option value="codeType">Code Type</option>
            <option value="assessment">Assessment</option>
            <option value="severity">Severity</option>
          </Form.Select>
        </Form.Group>

        <Form.Group>
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Sort By
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.sortBy}
            onChange={(e) => onUpdate('sortBy', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            <option value="total_desc">Count (High-Low)</option>
            <option value="total_asc">Count (Low-High)</option>
            <option value="alpha">Alphabetical</option>
          </Form.Select>
        </Form.Group>
      </div>
    </div>
  );
};

export default SlicerSettings;
