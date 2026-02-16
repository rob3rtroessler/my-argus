import React from 'react';
import clsx from 'clsx';

const InteractiveKPICard = ({ 
  title, 
  score, 
  errorRate, 
  isActive, 
  onClick,
  color = 'primary' 
}) => {
  return (
    <div 
      className={clsx(
        "card h-100 border transition-all cursor-pointer",
        isActive ? `border-${color} shadow-sm bg-light` : "border-light bg-white hover-shadow"
      )}
      onClick={onClick}
      style={{ 
        cursor: 'pointer', 
        transition: 'all 0.2s ease',
        borderWidth: isActive ? '2px' : '1px'
      }}
    >
      <div className="card-body p-2 text-center d-flex flex-column justify-content-center">
        <h6 className="card-subtitle mb-1 text-muted small text-uppercase fw-bold" style={{ fontSize: '0.7rem' }}>
          {title}
        </h6>
        <h3 className={clsx("card-title mb-0 fw-bold", `text-${isActive ? color : 'dark'}`)}>
          {score}
        </h3>
        {errorRate !== undefined && (
            <small className={clsx("mt-1 fw-medium", errorRate > 0.5 ? "text-danger" : "text-success")}>
                {Math.round(errorRate * 100)}% Err
            </small>
        )}
      </div>
    </div>
  );
};

export default InteractiveKPICard;

