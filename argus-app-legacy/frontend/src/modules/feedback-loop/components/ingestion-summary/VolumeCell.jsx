/**
 * VolumeCell - Case count display
 */
import React from 'react';

export default function VolumeCell({ total }) {
  const formatted = total?.toLocaleString() ?? '—';
  
  return (
    <div className="volume-cell">
      <span className="volume-value">{formatted}</span>
    </div>
  );
}

