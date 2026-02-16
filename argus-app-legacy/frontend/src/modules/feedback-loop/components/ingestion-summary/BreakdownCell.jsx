/**
 * BreakdownCell - Clickable number cell with optional highlighting
 * 
 * Variants:
 * - default: standard cell
 * - opportunity: purple tint (Manual Full - automation opportunities)
 * - revision: orange tint (Auto Miss - needs revision)
 */
import React from 'react';

export default function BreakdownCell({ 
  value, 
  variant = 'default',
  onClick,
}) {
  const hasValue = value > 0;
  const formatted = hasValue ? value.toLocaleString() : '—';
  
  const classNames = [
    'breakdown-cell',
    variant !== 'default' && `variant-${variant}`,
    hasValue && 'has-value',
    onClick && 'clickable',
  ].filter(Boolean).join(' ');
  
  const handleClick = (e) => {
    if (hasValue && onClick) {
      e.stopPropagation();
      onClick();
    }
  };
  
  return (
    <button 
      type="button"
      className={classNames}
      onClick={handleClick}
      disabled={!hasValue}
    >
      {formatted}
    </button>
  );
}

