/**
 * Sunburst Context Menu
 * 
 * Right-click menu for sunburst segments.
 * Uses React Portal to render at document.body level for proper positioning.
 * 
 * Actions:
 * - Add as sampling condition (with case count input)
 * - Explore sample cases (instant, uses preview_uci_list)
 * - Fetch 100 cases (API call)
 */
import React, { useEffect, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { useCurator } from '../context/CuratorContext';

export default function SunburstContextMenu() {
  const menuRef = useRef(null);
  const [caseCount, setCaseCount] = useState(50);
  
  const {
    contextMenu,
    hideContextMenu,
    exploreSampleCases,
    addSamplingCondition,
    track,
    drilldownPath,
  } = useCurator();
  
  const { visible, position, segment } = contextMenu;
  
  // Reset case count when menu opens
  useEffect(() => {
    if (visible) {
      setCaseCount(50);
    }
  }, [visible]);
  
  // Debug log
  useEffect(() => {
    if (visible) {
      console.log('%c📋 CONTEXT MENU VISIBLE', 'color: #10b981; font-weight: bold', {
        position,
        segment: segment?.value,
      });
    }
  }, [visible, position, segment]);
  
  // Close menu when clicking outside
  useEffect(() => {
    if (!visible) return;
    
    const handleClickOutside = (e) => {
      if (menuRef.current && !menuRef.current.contains(e.target)) {
        hideContextMenu();
      }
    };
    
    const handleKeyDown = (e) => {
      if (e.key === 'Escape') {
        hideContextMenu();
      }
    };
    
    // Use timeout to avoid immediate close from the right-click event
    const timeoutId = setTimeout(() => {
      document.addEventListener('mousedown', handleClickOutside);
      document.addEventListener('keydown', handleKeyDown);
    }, 10);
    
    return () => {
      clearTimeout(timeoutId);
      document.removeEventListener('mousedown', handleClickOutside);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, [visible, hideContextMenu]);
  
  // Handle explore sample cases (instant preview)
  const handleExploreSamples = () => {
    if (segment) {
      exploreSampleCases(segment);
    }
  };
  
  // Handle add as sampling condition
  const handleAddSamplingCondition = () => {
    if (!segment) return;
    
    // Build filters from:
    // 1. Track (preselected filters that shifted the root)
    // 2. Ancestor path (the FULL path from D3 tree root to clicked node)
    const filters = {};
    
    // Add track values (these shift the root, so they apply to everything)
    Object.entries(track || {}).forEach(([column, values]) => {
      if (values && values.length > 0) {
        filters[column] = values[0]; // Use first value if multiple
      }
    });
    
    // Add ancestor path values (this includes everything from root to clicked node)
    // This captures: ring 1 parent + ring 2 clicked segment (+ any deeper levels)
    if (segment.ancestorPath && segment.ancestorPath.length > 0) {
      segment.ancestorPath.forEach(({ column, value }) => {
        if (column && value) {
          filters[column] = value;
        }
      });
    } else {
      // Fallback: use drilldown path + current segment (legacy behavior)
      (drilldownPath || []).forEach(({ column, value }) => {
        if (column && value) {
          filters[column] = value;
        }
      });
      
      if (segment.column && segment.value) {
        filters[segment.column] = segment.value;
      }
    }
    
    console.log('%c📝 ADD SAMPLING CONDITION', 'color: #8b5cf6; font-weight: bold', {
      filters,
      caseCount,
      segment,
      track,
      ancestorPath: segment.ancestorPath,
    });
    
    addSamplingCondition(filters, caseCount);
    hideContextMenu();
  };
  
  // Handle fetch with custom count (just fetch to preview)
  const handleFetchCases = () => {
    hideContextMenu();
    if (segment && segment.onFetchCases) {
      segment.onFetchCases({ ...segment, limit: caseCount }, caseCount);
    }
  };
  
  // Handle sample, fetch, and select (add condition + fetch + add to basket)
  const handleSampleFetchSelect = () => {
    if (!segment) return;
    
    // Build filters
    const filters = {};
    Object.entries(track || {}).forEach(([column, values]) => {
      if (values && values.length > 0) {
        filters[column] = values[0];
      }
    });
    
    if (segment.ancestorPath && segment.ancestorPath.length > 0) {
      segment.ancestorPath.forEach(({ column, value }) => {
        if (column && value) {
          filters[column] = value;
        }
      });
    } else {
      (drilldownPath || []).forEach(({ column, value }) => {
        if (column && value) {
          filters[column] = value;
        }
      });
      if (segment.column && segment.value) {
        filters[segment.column] = segment.value;
      }
    }
    
    // Add sampling condition
    const newCondition = addSamplingCondition(filters, caseCount);
    
    console.log('%c🛒 SAMPLE, FETCH & SELECT', 'color: #10b981; font-weight: bold', {
      filters,
      caseCount,
      newCondition,
    });
    
    // Trigger fetch with the condition_id so basket knows which condition these cases belong to
    hideContextMenu();
    if (segment.onFetchCases) {
      segment.onFetchCases({ 
        ...segment, 
        limit: caseCount,
        condition_id: newCondition?.condition_id,
        autoAddToBasket: true, // Signal to auto-add to basket
      }, caseCount);
    }
  };
  
  if (!visible || !segment) return null;
  
  // Build hierarchy path string from ancestorPath
  const buildHierarchyPath = () => {
    const parts = [];
    
    // Add track values first (if any)
    Object.entries(track || {}).forEach(([column, values]) => {
      if (values && values.length > 0) {
        parts.push(values[0]);
      }
    });
    
    // Add ancestor path values (this includes the full path to clicked segment)
    if (segment.ancestorPath && segment.ancestorPath.length > 0) {
      segment.ancestorPath.forEach(({ value }) => {
        if (value && !parts.includes(value)) {
          parts.push(value);
        }
      });
    } else if (segment.value) {
      parts.push(segment.value);
    }
    
    return parts;
  };
  
  const hierarchyPath = buildHierarchyPath();
  
  // Calculate position - show right below and to the right of cursor
  const menuStyle = {
    position: 'fixed',
    left: position.x,
    top: position.y,
    zIndex: 999999,
    minWidth: 240,
  };
  
  // Use portal to render at body level (escapes any overflow:hidden or transform)
  return createPortal(
    <div
      ref={menuRef}
      className="sunburst-context-menu bg-white rounded shadow-lg border"
      style={menuStyle}
    >
      {/* Header - Hierarchy Path + Case Count */}
      <div className="px-3 py-2" style={{ backgroundColor: '#fafafa' }}>
        {/* Hierarchy path as pills - use segment color */}
        <div className="d-flex flex-wrap align-items-center gap-1 mb-1">
          {hierarchyPath.map((value, i) => {
            // Use segment color for styling
            const segmentColor = segment.color || '#973DDA';
            return (
              <span key={i} className="d-flex align-items-center">
                {i > 0 && <span className="text-muted mx-1" style={{ fontSize: '0.65rem' }}>›</span>}
                <span 
                  className="badge"
                  style={{ 
                    fontSize: '0.7rem', 
                    fontWeight: 500,
                    backgroundColor: `${segmentColor}15`,
                    color: segmentColor,
                    border: `1px solid ${segmentColor}40`,
                  }}
                >
                  {value}
                </span>
              </span>
            );
          })}
        </div>
        {/* Case count */}
        <div className="text-muted" style={{ fontSize: '0.75rem' }}>
          <strong>{segment.count?.toLocaleString() || '?'}</strong> cases available
        </div>
      </div>
      
      <hr className="my-0" />
      
      {/* Preview samples - quick action (first, most common action) */}
      <div className="px-3 py-2">
        <button
          className="btn btn-sm w-100 d-flex align-items-center gap-2"
          style={{ 
            fontSize: '0.75rem', 
            backgroundColor: 'rgba(219, 172, 255, 0.15)',
            border: '1px solid rgba(219, 172, 255, 0.4)',
            color: '#9D3BE7',
          }}
          onClick={handleExploreSamples}
        >
          <i className="bi bi-eye"></i>
          Preview samples
          <span className="ms-auto" style={{ fontSize: '0.65rem', opacity: 0.7 }}>instant</span>
        </button>
      </div>
      
      <hr className="my-0" />
      
      {/* Sampling options */}
      <div className="px-3 py-2">
        {/* Case volume input - left aligned */}
        <div className="d-flex align-items-center gap-2 mb-2">
          <input
            type="number"
            className="form-control form-control-sm"
            style={{ width: '65px', fontSize: '0.8rem' }}
            value={caseCount}
            onChange={(e) => setCaseCount(Math.max(1, parseInt(e.target.value) || 50))}
            min={1}
            max={segment.count || 10000}
          />
          <span className="text-muted" style={{ fontSize: '0.75rem' }}>case volume</span>
        </div>
        
        {/* Action buttons - stacked */}
        <div className="d-flex flex-column gap-1">
          <button
            className="btn btn-sm w-100 d-flex align-items-center gap-2"
            style={{ 
              fontSize: '0.75rem', 
              backgroundColor: 'rgba(151, 61, 218, 0.08)',
              border: '1px solid rgba(151, 61, 218, 0.25)',
              color: '#973DDA',
            }}
            onClick={handleAddSamplingCondition}
          >
            <i className="bi bi-plus-circle"></i>
            Add as sampling condition
          </button>
          <button
            className="btn btn-sm w-100 d-flex align-items-center gap-2"
            style={{ 
              fontSize: '0.75rem', 
              backgroundColor: 'rgba(254, 110, 78, 0.08)',
              border: '1px solid rgba(254, 110, 78, 0.25)',
              color: '#FE6E4E',
            }}
            onClick={handleFetchCases}
          >
            <i className="bi bi-database-down"></i>
            Fetch cases
          </button>
          <button
            className="btn btn-sm w-100 d-flex align-items-center gap-2"
            style={{ 
              fontSize: '0.75rem', 
              backgroundColor: 'rgba(207, 193, 127, 0.15)',
              border: '1px solid rgba(207, 193, 127, 0.4)',
              color: '#a69a5a',
            }}
            onClick={handleSampleFetchSelect}
          >
            <i className="bi bi-cart-check"></i>
            Sample, fetch &amp; select
          </button>
        </div>
      </div>
    </div>,
    document.body
  );
}

