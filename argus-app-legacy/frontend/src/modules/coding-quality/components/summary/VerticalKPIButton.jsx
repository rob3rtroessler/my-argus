import React from 'react';
import clsx from 'clsx';

const VerticalKPIButton = ({ 
  label, 
  score, 
  isActive, 
  onClick, 
  color = 'primary' 
}) => {
  return (
    <button
      onClick={onClick}
      className={clsx(
        "btn w-100 d-flex justify-content-between align-items-center mb-2 p-3 transition-all text-start",
        isActive ? `btn-${color} text-white shadow-sm` : "btn-outline-light text-dark border hover-shadow"
      )}
      style={{ 
        transition: 'all 0.2s ease',
        transform: isActive ? 'scale(1.02)' : 'scale(1)',
        borderLeft: isActive ? 'none' : '4px solid transparent',
        borderLeftColor: !isActive && 'var(--cmx-gray-200)' 
      }}
    >
      <div className="fw-bold text-uppercase small" style={{ letterSpacing: '0.5px' }}>
        {label}
      </div>
      <div className="h5 mb-0 fw-bold">
        {score}
      </div>
    </button>
  );
};

export default VerticalKPIButton;

