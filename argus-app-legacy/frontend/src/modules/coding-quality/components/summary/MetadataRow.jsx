import React from 'react';

const MetadataRow = ({ 
  casesCount, 
  serviceLine, 
  healthSystem, 
  acceptability,
  labelTypes,
  enrichmentLevel,
  caseLevelEvaluation
}) => {
  // Label style helper
  const labelStyle = { 
    fontSize: '0.6rem', 
    letterSpacing: '0.5px', 
    fontWeight: 500 
  };

  // Pill style - neutral color, button-like border-radius (6px)
  const pillStyle = {
    fontSize: '0.7rem',
    fontWeight: 500,
    padding: '3px 8px',
    borderRadius: '6px',
    display: 'inline-block',
    backgroundColor: '#f8f9fa',
    color: '#495057',
    border: '1px solid #e9ecef'
  };

  // Separator style
  const separatorStyle = {
    color: '#dee2e6',
    margin: '0 4px',
    fontWeight: 300
  };

  return (
    <div>
      {/* Row 1: Health System & Service Line */}
      <div className="d-flex gap-3 mb-2">
        <div className="flex-grow-1">
          <div className="text-uppercase text-muted" style={{ ...labelStyle, marginBottom: '2px' }}>
            Health System
          </div>
          <span style={pillStyle}>{healthSystem || '—'}</span>
        </div>
        <div className="flex-grow-1">
          <div className="text-uppercase text-muted" style={{ ...labelStyle, marginBottom: '2px' }}>
            Service Line
          </div>
          <span style={pillStyle}>{serviceLine || '—'}</span>
        </div>
      </div>

      {/* Row 2: Enrichment & Labels (combined) */}
      <div className="mb-2">
        <div className="text-uppercase text-muted" style={{ ...labelStyle, marginBottom: '2px' }}>
          Enrichment & Labels
        </div>
        <div className="d-flex align-items-center flex-wrap gap-1">
          {/* Enrichment Level */}
          <span style={pillStyle}>
            {enrichmentLevel != null ? `L${enrichmentLevel}` : '—'}
          </span>
          
          {/* Separator */}
          {labelTypes && labelTypes.length > 0 && (
            <span style={separatorStyle}>│</span>
          )}
          
          {/* Label Types */}
          {labelTypes && labelTypes.length > 0 && labelTypes.map(lt => (
            <span key={lt} style={pillStyle}>{lt}</span>
          ))}
        </div>
      </div>

      {/* Row 3: Cases & Acceptability */}
      <div className="d-flex gap-2">
        {/* Cases */}
        <div 
          className="flex-grow-1 text-center py-2 px-2"
          style={{ backgroundColor: '#f8f9fa', borderRadius: '6px' }}
        >
          <div className="text-uppercase text-muted" style={labelStyle}>
            Cases
          </div>
          <span style={{ fontSize: '0.85rem', fontWeight: 600, color: '#212529' }}>
            {casesCount?.toLocaleString() || '—'}
          </span>
        </div>

        {/* Acceptability */}
        <div 
          className="flex-grow-1 text-center py-2 px-2"
          style={{ backgroundColor: '#f8f9fa', borderRadius: '6px' }}
        >
          <div className="text-uppercase text-muted" style={labelStyle}>
            Acceptability
          </div>
          <span style={{ 
            fontSize: '0.85rem', 
            fontWeight: 600, 
            color: parseFloat(acceptability) >= 90 ? '#198754' : '#212529'
          }}>
            {acceptability ? `${acceptability}%` : '—'}
          </span>
        </div>
      </div>
    </div>
  );
};

export default MetadataRow;
