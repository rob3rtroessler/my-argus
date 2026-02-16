import React from 'react';
import clsx from 'clsx';

const TotalScoreDisplay = ({ 
  score, 
  isActive, 
  onClick 
}) => {
  // CMX Coral Hex: #FE6E4E
  const coralStyle = {
      color: '#FE6E4E',
      borderColor: '#FE6E4E',
      backgroundColor: 'rgba(254, 110, 78, 0.1)' // ~10% opacity
  };

  return (
    <div 
      onClick={onClick}
      className={clsx(
        "p-2 text-center cursor-pointer transition-all border rounded mb-2",
        !isActive && "bg-light border-transparent hover-bg-light"
      )}
      style={{ 
        cursor: 'pointer',
        transition: 'all 0.2s ease',
        ...(isActive ? coralStyle : {})
      }}
    >
      <div 
        className={clsx("text-uppercase mb-0 small", isActive ? "fw-bold" : "text-muted fw-bold")} 
        style={{ letterSpacing: '0.5px', fontSize: '0.6rem', color: isActive ? '#FE6E4E' : undefined }}
      >
        Total Score
      </div>
      <div 
        className={clsx("h3 mb-0 fw-light", !isActive && "text-dark")} 
        style={{ fontSize: '1.75rem', color: isActive ? '#FE6E4E' : undefined }}
      >
        {score}
      </div>
    </div>
  );
};

export default TotalScoreDisplay;
