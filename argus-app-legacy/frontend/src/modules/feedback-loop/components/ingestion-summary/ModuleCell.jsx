/**
 * ModuleCell - Health System + Service Line pills
 */
import React from 'react';

const SL_STYLES = {
  Radiology: { bg: '#e3f2fd', color: '#1976d2', abbrev: 'Rad' },
  Pathology: { bg: '#fce4ec', color: '#c2185b', abbrev: 'Path' },
  default: { bg: '#f5f5f5', color: '#616161', abbrev: null },
};

export default function ModuleCell({ hs, sl }) {
  const slStyle = SL_STYLES[sl] || SL_STYLES.default;
  const slAbbrev = slStyle.abbrev || sl?.substring(0, 4) || '—';
  
  return (
    <div className="module-cell">
      <span className="hs-pill">{hs || '—'}</span>
      <span 
        className="sl-pill" 
        style={{ background: slStyle.bg, color: slStyle.color }}
      >
        {slAbbrev}
      </span>
    </div>
  );
}

