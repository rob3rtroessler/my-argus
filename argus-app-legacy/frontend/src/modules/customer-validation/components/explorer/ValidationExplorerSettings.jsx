/**
 * Settings panel for ValidationExplorerTile
 * Same pattern as CodingQuality ExplorerSettings
 */

import React from 'react';
import { Form } from 'react-bootstrap';
import { VALIDATION_EXPLORER_FIELDS } from '../../constants/schema';

const ValidationExplorerSettings = ({ 
  config, 
  onConfigChange, 
}) => {
  const handleChange = (key, value) => {
    onConfigChange({ ...config, [key]: value });
  };

  return (
    <div 
      className="bg-white p-3"
      style={{ 
        width: '240px',
        border: '1px solid #e9ecef',
        borderRadius: '6px',
      }}
    >
      {/* AXES Section */}
      <div className="mb-2">
        <div 
          className="text-uppercase fw-bold mb-2" 
          style={{ fontSize: '0.6rem', letterSpacing: '0.5px', color: '#973DDA' }}
        >
          Axes
        </div>
        
        <Form.Group className="mb-2">
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            X-Axis
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.xField} 
            onChange={(e) => handleChange('xField', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            {VALIDATION_EXPLORER_FIELDS.xAxis.map(f => (
              <option key={f.value} value={f.value}>{f.label}</option>
            ))}
          </Form.Select>
        </Form.Group>

        <Form.Group>
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Y-Axis
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.yField} 
            onChange={(e) => handleChange('yField', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            {VALIDATION_EXPLORER_FIELDS.yAxis.map(f => (
              <option key={f.value} value={f.value}>{f.label}</option>
            ))}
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
            Color By
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.colorField || '_severity'} 
            onChange={(e) => handleChange('colorField', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            {VALIDATION_EXPLORER_FIELDS.color.map(f => (
              <option key={f.value} value={f.value}>{f.label}</option>
            ))}
          </Form.Select>
        </Form.Group>

        <Form.Group>
          <Form.Label 
            className="mb-1 d-block small fw-bold text-muted" 
            style={{ fontSize: '0.7rem' }}
          >
            Size By
          </Form.Label>
          <Form.Select 
            size="sm" 
            value={config.sizeField || 'count'} 
            onChange={(e) => handleChange('sizeField', e.target.value)}
            style={{ fontSize: '0.75rem' }}
          >
            {VALIDATION_EXPLORER_FIELDS.size.map(f => (
              <option key={f.value} value={f.value}>{f.label}</option>
            ))}
          </Form.Select>
        </Form.Group>
      </div>

      <hr className="my-2" style={{ borderColor: '#e9ecef' }} />

      {/* AGGREGATION Section */}
      <div>
        <div 
          className="text-uppercase fw-bold mb-2" 
          style={{ fontSize: '0.6rem', letterSpacing: '0.5px', color: '#973DDA' }}
        >
          Aggregation
        </div>

        <div className="form-check form-switch">
          <input
            className="form-check-input"
            type="checkbox"
            id="cv-aggregate-switch"
            checked={config.aggregation?.enabled ?? true}
            onChange={(e) => handleChange('aggregation', { enabled: e.target.checked })}
            style={{ cursor: 'pointer' }}
          />
          <label 
            className="form-check-label small" 
            htmlFor="cv-aggregate-switch"
            style={{ fontSize: '0.75rem', cursor: 'pointer' }}
          >
            Aggregate overlapping points
          </label>
        </div>
      </div>
    </div>
  );
};

export default ValidationExplorerSettings;

