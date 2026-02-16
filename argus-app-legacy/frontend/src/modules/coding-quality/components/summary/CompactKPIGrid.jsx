import React from 'react';
import clsx from 'clsx';

const CompactKPIGrid = ({ 
  cptScore, icdScore, modifierScore, 
  activeField, 
  onSelect 
}) => {
  // CMX Coral Hex: #FE6E4E
  const coralStyle = {
      color: '#FE6E4E',
      borderColor: '#FE6E4E',
      backgroundColor: 'rgba(254, 110, 78, 0.1)' // ~10% opacity
  };

  const items = [
    { id: 'cpt_new_score', label: 'CPT', value: cptScore },
    { id: 'icd_new_score', label: 'ICD', value: icdScore },
    { id: 'modifier_new_score', label: 'MOD', value: modifierScore }
  ];

  return (
    <div className="row g-2">
      {items.map(item => {
        const isActive = activeField === item.id;
        return (
          <div key={item.id} className="col-4">
            <button
              onClick={() => onSelect(item.id)}
              className={clsx(
                "btn w-100 p-1 d-flex flex-column align-items-center justify-content-center transition-all border",
                !isActive && "bg-light border-transparent hover-bg-light"
              )}
              style={{ 
                  height: 'auto',
                  ...(isActive ? coralStyle : {})
              }}
            >
              <div 
                className={clsx("small mb-0 fw-bold", !isActive && "text-muted")} 
                style={{ fontSize: '0.6rem', color: isActive ? '#FE6E4E' : undefined }}
              >
                {item.label}
              </div>
              <div 
                className={clsx("h6 mb-0 fw-medium", !isActive && "text-dark")} 
                style={{ color: isActive ? '#FE6E4E' : undefined }}
              >
                {item.value}
              </div>
            </button>
          </div>
        );
      })}
    </div>
  );
};

export default CompactKPIGrid;
