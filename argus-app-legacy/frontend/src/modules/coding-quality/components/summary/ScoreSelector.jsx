import React from 'react';

/**
 * ScoreSelector - Unified 4-column score selector
 * All scores in one row with button-style design
 * Active score highlighted with coral accent
 */
const ScoreSelector = ({ 
  totalScore,
  cptScore, 
  icdScore, 
  modifierScore,
  activeField, 
  onSelect 
}) => {
  // CMX Coral for active state
  const coralColor = '#FE6E4E';
  
  const scores = [
    { id: 'total_new_score', label: 'TOTAL', value: totalScore },
    { id: 'cpt_new_score', label: 'CPT', value: cptScore },
    { id: 'icd_new_score', label: 'ICD', value: icdScore },
    { id: 'modifier_new_score', label: 'MOD', value: modifierScore }
  ];

  return (
    <div 
      className="d-flex"
      style={{ 
        borderRadius: '6px',
        overflow: 'hidden',
        border: '1px solid #e9ecef'
      }}
    >
      {scores.map((score, index) => {
        const isActive = activeField === score.id;
        
        return (
          <button
            key={score.id}
            onClick={() => onSelect(score.id)}
            className="flex-grow-1 border-0 px-1"
            style={{
              paddingTop: '6px',
              paddingBottom: '8px', 
              backgroundColor: isActive ? 'rgba(254, 110, 78, 0.08)' : '#fff',
              cursor: 'pointer',
              transition: 'all 0.15s ease',
              borderRight: index < scores.length - 1 ? '1px solid #e9ecef' : 'none',
              position: 'relative'
            }}
          >
            {/* Label */}
            <div 
              style={{ 
                fontSize: '0.6rem', 
                fontWeight: 600,
                letterSpacing: '0.5px',
                color: isActive ? coralColor : '#6c757d',
                marginBottom: '2px'
              }}
            >
              {score.label}
            </div>
            
            {/* Value - 2 decimals */}
            <div 
              style={{ 
                fontSize: '0.85rem', 
                fontWeight: 600,
                color: isActive ? coralColor : '#212529'
              }}
            >
              {score.value}
            </div>
            
            {/* Active indicator bar */}
            {isActive && (
              <div 
                style={{
                  position: 'absolute',
                  bottom: 0,
                  left: '20%',
                  right: '20%',
                  height: '3px',
                  backgroundColor: coralColor,
                  borderRadius: '3px 3px 0 0'
                }}
              />
            )}
          </button>
        );
      })}
    </div>
  );
};

export default ScoreSelector;

