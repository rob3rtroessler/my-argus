// Mini Severity Bar
// Small stacked horizontal bar showing Low/Med/High distribution

import React, { useMemo } from 'react';

const MiniSeverityBar = ({ low = 0, med = 0, high = 0, height = 16 }) => {
  const total = low + med + high;
  
  const percentages = useMemo(() => {
    if (total === 0) return { low: 0, med: 0, high: 0 };
    return {
      low: (low / total) * 100,
      med: (med / total) * 100,
      high: (high / total) * 100,
    };
  }, [low, med, high, total]);

  if (total === 0) {
    return (
      <div 
        style={{ 
          height: `${height}px`, 
          backgroundColor: '#e9ecef', 
          borderRadius: '4px',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center'
        }}
      >
        <span className="text-muted" style={{ fontSize: '9px' }}>No data</span>
      </div>
    );
  }

  return (
    <div 
      className="d-flex overflow-hidden" 
      style={{ 
        height: `${height}px`, 
        borderRadius: '4px',
        backgroundColor: '#e9ecef'
      }}
      title={`Low: ${low.toLocaleString()} (${percentages.low.toFixed(1)}%) | Med: ${med.toLocaleString()} (${percentages.med.toFixed(1)}%) | High: ${high.toLocaleString()} (${percentages.high.toFixed(1)}%)`}
    >
      {/* Low (Green) */}
      {percentages.low > 0 && (
        <div 
          style={{ 
            width: `${percentages.low}%`, 
            backgroundColor: '#198754',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            transition: 'width 0.2s ease'
          }}
        >
          {percentages.low >= 15 && (
            <span style={{ color: 'white', fontSize: '9px', fontWeight: 500 }}>
              {percentages.low.toFixed(0)}%
            </span>
          )}
        </div>
      )}
      
      {/* Med (Yellow/Amber) */}
      {percentages.med > 0 && (
        <div 
          style={{ 
            width: `${percentages.med}%`, 
            backgroundColor: '#ffc107',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            transition: 'width 0.2s ease'
          }}
        >
          {percentages.med >= 15 && (
            <span style={{ color: '#000', fontSize: '9px', fontWeight: 500 }}>
              {percentages.med.toFixed(0)}%
            </span>
          )}
        </div>
      )}
      
      {/* High (Red) */}
      {percentages.high > 0 && (
        <div 
          style={{ 
            width: `${percentages.high}%`, 
            backgroundColor: '#dc3545',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center',
            transition: 'width 0.2s ease'
          }}
        >
          {percentages.high >= 15 && (
            <span style={{ color: 'white', fontSize: '9px', fontWeight: 500 }}>
              {percentages.high.toFixed(0)}%
            </span>
          )}
        </div>
      )}
    </div>
  );
};

export default MiniSeverityBar;

