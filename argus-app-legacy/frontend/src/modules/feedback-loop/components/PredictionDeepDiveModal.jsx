/**
 * PredictionDeepDiveModal
 * 
 * Full-screen modal for deep diving into a specific CMX prediction.
 * 
 * Layout:
 *   Row 1: Codeset Comparison - [Hospital Submitted] → [CMX Predicted] → [Match Result]
 *   Row 2: Reasons & Confidence - [Pre-Prediction] | [Confidence Distributions] | [Post-Prediction]
 *   Row 3: Case List - Paginated table of individual cases
 */
import React, { useState, useMemo, useCallback, useEffect } from 'react';
import { createPortal } from 'react-dom';
import { format } from 'd3';
import { useThresholds } from '../api/queries';

const fmt = format(',');
const fmtPct = format('.1%');

// =============================================================================
// Constants
// =============================================================================

const CASES_PER_PAGE = 25;

// =============================================================================
// CSV Export Utility
// =============================================================================

function downloadCasesAsCSV(cases, fblCodeset, prediction) {
  if (!cases || cases.length === 0) return;
  
  // Get all unique keys from all cases
  const allKeys = new Set();
  cases.forEach(c => {
    Object.keys(c).forEach(key => allKeys.add(key));
  });
  
  // Sort keys alphabetically for consistent column order, but put important ones first
  const priorityKeys = [
    'order_filler_number',
    'health_system_code',
    'service_line',
    'automation_category',
    'case_status',
    'date_of_service',
    '_input_file_date',
    'ml_cpt_confidence',
    'ml_icd_confidence',
    'pre_prediction_process_reason',
    'post_prediction_process_reason',
  ];
  
  const sortedKeys = [
    ...priorityKeys.filter(k => allKeys.has(k)),
    ...Array.from(allKeys).filter(k => !priorityKeys.includes(k)).sort(),
  ];
  
  // Escape CSV values
  const escapeCSV = (value) => {
    if (value === null || value === undefined) return '';
    const str = String(value);
    if (str.includes(',') || str.includes('"') || str.includes('\n')) {
      return `"${str.replace(/"/g, '""')}"`;
    }
    return str;
  };
  
  // Build CSV content
  const header = sortedKeys.map(escapeCSV).join(',');
  const rows = cases.map(c => 
    sortedKeys.map(key => escapeCSV(c[key])).join(',')
  );
  
  const csvContent = [header, ...rows].join('\n');
  
  // Create filename with context
  const cpt = fblCodeset?.cpt?.replace(/,\s*/g, '_') || 'unknown';
  const icd = fblCodeset?.icd?.replace(/,\s*/g, '_') || 'unknown';
  const timestamp = new Date().toISOString().split('T')[0];
  const filename = `case_deep_dive_${cpt}_${icd}_${timestamp}.csv`;
  
  // Trigger download
  const blob = new Blob([csvContent], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = url;
  link.download = filename;
  link.style.display = 'none';
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  URL.revokeObjectURL(url);
}

const MATCH_COLORS = {
  exact: { bg: '#e8f5e9', border: '#4caf50', text: '#2e7d32', label: 'Exact Match', icon: '✓' },
  partial: { bg: '#fff8e1', border: '#ffc107', text: '#f57c00', label: 'Partial Match', icon: '≈' },
  miss: { bg: '#ffebee', border: '#ef5350', text: '#c62828', label: 'Different', icon: '✗' },
};

const HISTOGRAM_COLORS = {
  cpt: '#336b7f',
  icd: '#8B6F61',
  threshold: '#e53935',
  aboveThreshold: '#4caf50',
};

// Shared card styles
const CARD_STYLE = {
  background: '#fff',
  border: '1px solid #e0e0e0',
  borderRadius: '6px',
  display: 'flex',
  flexDirection: 'column',
  overflow: 'hidden',
};

const CARD_HEADER_STYLE = {
  padding: '8px 12px',
  background: '#f8f9fa',
  borderBottom: '1px solid #e8e8e8',
  fontSize: '10px',
  fontWeight: 600,
  color: '#666',
  textTransform: 'uppercase',
  letterSpacing: '0.5px',
  textAlign: 'center',
};

const CARD_BODY_STYLE = {
  padding: '12px',
  flex: 1,
  display: 'flex',
  flexDirection: 'column',
  justifyContent: 'center',
  alignItems: 'center',
};

// =============================================================================
// Row 1: Codeset Comparison Cards
// =============================================================================

function CodesetCard({ title, cpt, icd, accentColor = null }) {
  return (
    <div style={{ 
      ...CARD_STYLE, 
      flex: 1,
      borderColor: accentColor || '#e0e0e0',
    }}>
      <div style={{ 
        ...CARD_HEADER_STYLE,
        background: accentColor ? `${accentColor}10` : '#f8f9fa',
        color: accentColor || '#666',
      }}>
        {title}
      </div>
      <div style={{ ...CARD_BODY_STYLE, padding: '10px 12px' }}>
        <div style={{ 
          fontFamily: 'ui-monospace, SFMono-Regular, monospace', 
          fontSize: '13px', 
          fontWeight: 600,
          color: '#333',
          marginBottom: '4px',
          textAlign: 'center',
        }}>
          {cpt || '—'}
        </div>
        <div style={{ 
          fontFamily: 'ui-monospace, SFMono-Regular, monospace', 
          fontSize: '11px', 
          color: '#666',
          textAlign: 'center',
          maxWidth: '180px',
          overflow: 'hidden',
          textOverflow: 'ellipsis',
        }}>
          {icd || '—'}
        </div>
      </div>
    </div>
  );
}

function MatchResultCard({ matchType, caseCount, totalCases }) {
  const matchStyle = MATCH_COLORS[matchType] || MATCH_COLORS.miss;
  const percentage = totalCases > 0 ? (caseCount / totalCases) * 100 : 0;
  
  return (
    <div style={{ 
      ...CARD_STYLE, 
      flex: 1,
      borderColor: matchStyle.border,
      background: matchStyle.bg,
    }}>
      <div style={{ 
        ...CARD_HEADER_STYLE,
        background: 'transparent',
        color: matchStyle.text,
        borderBottom: `1px solid ${matchStyle.border}40`,
      }}>
        Match Result
      </div>
      <div style={{ ...CARD_BODY_STYLE, padding: '10px 12px', gap: '2px' }}>
        <div style={{ 
          fontSize: '18px', 
          fontWeight: 700,
          color: matchStyle.text,
          display: 'flex',
          alignItems: 'center',
          gap: '6px',
        }}>
          <span>{matchStyle.icon}</span>
          <span>{matchStyle.label}</span>
        </div>
        <div style={{ fontSize: '12px', color: matchStyle.text, fontWeight: 500 }}>
          {fmt(caseCount)} cases ({percentage.toFixed(1)}%)
        </div>
      </div>
    </div>
  );
}

function Arrow() {
  return (
    <div style={{ 
      display: 'flex', 
      alignItems: 'center', 
      justifyContent: 'center',
      width: '40px',
      flexShrink: 0,
    }}>
      <svg width="24" height="24" viewBox="0 0 24 24" fill="none">
        <path 
          d="M5 12H19M19 12L13 6M19 12L13 18" 
          stroke="#ccc" 
          strokeWidth="2" 
          strokeLinecap="round" 
          strokeLinejoin="round"
        />
      </svg>
    </div>
  );
}

// =============================================================================
// Row 2: Reasons & Confidence Cards
// =============================================================================

function ProcessingReasonsCard({ title, reasons, color, onBarClick, selectedReason }) {
  const entries = useMemo(() => {
    return Object.entries(reasons || {})
      .filter(([, count]) => count > 0)
      .sort((a, b) => b[1] - a[1]);
  }, [reasons]);
  
  const maxCount = entries.length > 0 ? entries[0][1] : 1;
  const total = entries.reduce((sum, [, c]) => sum + c, 0);
  
  return (
    <div style={{ ...CARD_STYLE, flex: 1 }}>
      <div style={CARD_HEADER_STYLE}>
        {title}
      </div>
      <div style={{ padding: '12px 16px', flex: 1, overflow: 'auto' }}>
        {entries.length === 0 ? (
          <div style={{ 
            color: '#999', 
            fontSize: '11px', 
            textAlign: 'center',
            padding: '20px',
          }}>
            No processing reasons recorded
          </div>
        ) : (
          <div style={{ display: 'flex', flexDirection: 'column', gap: '6px' }}>
            {entries.slice(0, 6).map(([reason, count]) => {
              const isSelected = selectedReason === reason;
              return (
                <div 
                  key={reason} 
                  onClick={() => onBarClick?.(reason)}
                  style={{ 
                    display: 'flex', 
                    alignItems: 'center', 
                    gap: '8px',
                    cursor: 'pointer',
                    padding: '2px',
                    borderRadius: '4px',
                    background: isSelected ? 'rgba(126, 87, 194, 0.1)' : 'transparent',
                  }}
                >
                  <div style={{ 
                    flex: 1, 
                    height: '20px', 
                    background: '#f5f5f5', 
                    borderRadius: '4px',
                    overflow: 'hidden',
                    position: 'relative',
                    border: isSelected ? '2px solid #7e57c2' : '2px solid transparent',
                  }}>
                    <div style={{
                      width: `${(count / maxCount) * 100}%`,
                      height: '100%',
                      background: isSelected ? '#7e57c2' : color,
                      opacity: isSelected ? 1 : 0.7,
                    }} />
                    <span style={{ 
                      position: 'absolute',
                      left: '8px',
                      top: '50%',
                      transform: 'translateY(-50%)',
                      fontSize: '9px', 
                      color: isSelected ? '#7e57c2' : '#333',
                      fontWeight: isSelected ? 600 : 500,
                      whiteSpace: 'nowrap',
                      overflow: 'hidden',
                      textOverflow: 'ellipsis',
                      maxWidth: 'calc(100% - 16px)',
                    }}>
                      {reason}
                    </span>
                  </div>
                  <span style={{ 
                    fontSize: '10px', 
                    fontWeight: 500, 
                    minWidth: '50px', 
                    textAlign: 'right',
                    color: isSelected ? '#7e57c2' : '#666',
                  }}>
                    {count} ({((count / total) * 100).toFixed(0)}%)
                  </span>
                </div>
              );
            })}
            {entries.length > 6 && (
              <div style={{ fontSize: '10px', color: '#888', textAlign: 'center', marginTop: '4px' }}>
                +{entries.length - 6} more reasons
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

function ConfidenceCard({ 
  cptConfidences, 
  icdConfidences, 
  thresholds,
  selectedVersion,
  onVersionChange,
  versionOptions,
  cptTarget,
  icdTarget,
  onCptTargetChange,
  onIcdTargetChange,
  applicationTargets,
  onCptBrush,
  onIcdBrush,
  cptBrushRange,
  icdBrushRange,
}) {
  return (
    <div style={{ ...CARD_STYLE, flex: 1.5 }}>
      <div style={{ 
        ...CARD_HEADER_STYLE, 
        display: 'flex', 
        justifyContent: 'center',
        alignItems: 'center',
        gap: '12px',
      }}>
        <span>Confidence Distributions</span>
        {versionOptions.length > 1 && (
          <select
            value={selectedVersion || ''}
            onChange={(e) => onVersionChange(e.target.value)}
            style={{
              padding: '2px 8px',
              borderRadius: '4px',
              border: '1px solid #ddd',
              fontSize: '9px',
              background: '#fff',
            }}
          >
            {versionOptions.map(v => (
              <option key={v} value={v}>{v}{v === versionOptions[0] ? ' (latest)' : ''}</option>
            ))}
          </select>
        )}
      </div>
      <div style={{ padding: '16px', display: 'flex', gap: '24px' }}>
        <ConfidenceHistogram
          values={cptConfidences}
          label="CPT"
          color={HISTOGRAM_COLORS.cpt}
          thresholds={thresholds?.cpt}
          selectedVersion={selectedVersion}
          target={cptTarget}
          onTargetChange={onCptTargetChange}
          applicationTarget={applicationTargets?.cpt}
          onBrush={onCptBrush}
          brushRange={cptBrushRange}
        />
        <div style={{ width: '1px', background: '#e8e8e8' }} />
        <ConfidenceHistogram
          values={icdConfidences}
          label="ICD"
          color={HISTOGRAM_COLORS.icd}
          thresholds={thresholds?.icd}
          selectedVersion={selectedVersion}
          target={icdTarget}
          onTargetChange={onIcdTargetChange}
          applicationTarget={applicationTargets?.icd}
          onBrush={onIcdBrush}
          brushRange={icdBrushRange}
        />
      </div>
    </div>
  );
}

function ConfidenceHistogram({ 
  values, 
  label, 
  color, 
  thresholds,
  selectedVersion,
  target,
  onTargetChange,
  applicationTarget,
  onBrush,
  brushRange,
}) {
  const containerRef = React.useRef(null);
  const [isDragging, setIsDragging] = useState(false);
  const [dragStart, setDragStart] = useState(null);
  const [dragEnd, setDragEnd] = useState(null);
  
  // Build 20 bins (0.05 each, from 0 to 1)
  const bins = useMemo(() => {
    const b = Array(20).fill(0);
    values.forEach(v => {
      const idx = Math.min(19, Math.floor(v * 20));
      b[idx]++;
    });
    return b;
  }, [values]);
  
  const maxCount = Math.max(...bins, 1);
  const avgConfidence = values.length > 0 
    ? values.reduce((a, b) => a + b, 0) / values.length 
    : 0;
  
  // Get version data for target-to-threshold mapping
  const versionData = useMemo(() => {
    if (!thresholds?.thresholds_by_version) return null;
    return thresholds.thresholds_by_version.find(v => v.threshold_version === selectedVersion);
  }, [thresholds, selectedVersion]);
  
  // Available targets from the current version
  const availableTargets = useMemo(() => {
    if (!versionData?.targets) return [];
    return versionData.targets.slice().sort((a, b) => a - b);
  }, [versionData]);
  
  // Compute threshold from target
  const computedThreshold = useMemo(() => {
    if (!versionData || target === null) return null;
    
    const targetIdx = versionData.targets.findIndex(t => Math.abs(t - target) < 0.001);
    if (targetIdx === -1) {
      // Find closest target
      let closest = 0;
      let closestDist = Infinity;
      versionData.targets.forEach((t, i) => {
        const dist = Math.abs(t - target);
        if (dist < closestDist) {
          closestDist = dist;
          closest = i;
        }
      });
      return versionData.thresholds[closest] ?? null;
    }
    
    return versionData.thresholds[targetIdx] ?? null;
  }, [versionData, target]);
  
  // Min and max targets for slider
  const targetRange = useMemo(() => {
    if (availableTargets.length === 0) return { min: 0.4, max: 0.99 };
    return {
      min: Math.min(...availableTargets),
      max: Math.max(...availableTargets),
    };
  }, [availableTargets]);
  
  // Convert mouse position to confidence value (0-1)
  const getConfidenceFromMouse = useCallback((e) => {
    if (!containerRef.current) return 0;
    const rect = containerRef.current.getBoundingClientRect();
    const x = e.clientX - rect.left - 6; // Account for padding
    const width = rect.width - 12;
    return Math.max(0, Math.min(1, x / width));
  }, []);
  
  const handleMouseDown = useCallback((e) => {
    const val = getConfidenceFromMouse(e);
    setIsDragging(true);
    setDragStart(val);
    setDragEnd(val);
  }, [getConfidenceFromMouse]);
  
  const handleMouseMove = useCallback((e) => {
    if (!isDragging) return;
    const val = getConfidenceFromMouse(e);
    setDragEnd(val);
  }, [isDragging, getConfidenceFromMouse]);
  
  const handleMouseUp = useCallback(() => {
    if (isDragging && dragStart !== null && dragEnd !== null) {
      const start = Math.min(dragStart, dragEnd);
      const end = Math.max(dragStart, dragEnd);
      // Only trigger brush if range is meaningful (> 0.02)
      if (end - start > 0.02) {
        onBrush?.({ start, end });
      } else {
        // Single click - snap to 0.05 bins
        const binIdx = Math.floor(start * 20);
        onBrush?.({ start: binIdx * 0.05, end: (binIdx + 1) * 0.05 });
      }
    }
    setIsDragging(false);
    setDragStart(null);
    setDragEnd(null);
  }, [isDragging, dragStart, dragEnd, onBrush]);
  
  // Check if a bin is within the brush range
  const isInBrushRange = useCallback((binStart, binEnd) => {
    if (!brushRange) return false;
    return binStart < brushRange.end && binEnd > brushRange.start;
  }, [brushRange]);
  
  // Check if a bin is within the active drag selection
  const isInDragRange = useCallback((binStart, binEnd) => {
    if (!isDragging || dragStart === null || dragEnd === null) return false;
    const start = Math.min(dragStart, dragEnd);
    const end = Math.max(dragStart, dragEnd);
    return binStart < end && binEnd > start;
  }, [isDragging, dragStart, dragEnd]);
  
  return (
    <div style={{ flex: 1 }}>
      {/* Header */}
      <div style={{ 
        display: 'flex', 
        justifyContent: 'space-between', 
        alignItems: 'center', 
        marginBottom: '8px',
      }}>
        <span style={{ fontSize: '11px', fontWeight: 600, color }}>
          {label}
        </span>
        <span style={{ fontSize: '10px', color: '#666' }}>
          Avg: <strong>{avgConfidence.toFixed(2)}</strong>
        </span>
      </div>
      
      {/* Histogram with brush */}
      <div 
        ref={containerRef}
        onMouseDown={handleMouseDown}
        onMouseMove={handleMouseMove}
        onMouseUp={handleMouseUp}
        onMouseLeave={handleMouseUp}
        style={{ 
          display: 'flex', 
          alignItems: 'flex-end', 
          height: '80px', 
          gap: '1px',
          background: '#fafafa',
          padding: '6px',
          borderRadius: '4px',
          position: 'relative',
          cursor: 'crosshair',
          userSelect: 'none',
        }}
      >
        {bins.map((count, i) => {
          const binStart = i * 0.05;
          const binEnd = (i + 1) * 0.05;
          const binMid = (binStart + binEnd) / 2;
          const isSelected = isInBrushRange(binStart, binEnd);
          const isDragSelected = isInDragRange(binStart, binEnd);
          
          // Color based on computed threshold
          let barColor = color;
          if (computedThreshold !== null && binMid >= computedThreshold) {
            barColor = HISTOGRAM_COLORS.aboveThreshold;
          }
          
          return (
            <div
              key={i}
              style={{
                flex: 1,
                height: `${(count / maxCount) * 100}%`,
                minHeight: count > 0 ? '2px' : 0,
                background: (isSelected || isDragSelected) ? '#7e57c2' : barColor,
                borderRadius: '1px 1px 0 0',
                opacity: (isSelected || isDragSelected) ? 1 : 0.7,
                transition: isDragging ? 'none' : 'all 0.1s ease',
                pointerEvents: 'none',
              }}
              title={`${binStart.toFixed(2)}–${binEnd.toFixed(2)}: ${count} cases`}
            />
          );
        })}
        
        {/* Brush selection overlay */}
        {brushRange && !isDragging && (
          <div
            style={{
              position: 'absolute',
              left: `calc(${brushRange.start * 100}% + 6px)`,
              width: `${(brushRange.end - brushRange.start) * 100}%`,
              top: 0,
              bottom: 0,
              background: 'rgba(126, 87, 194, 0.1)',
              border: '1px solid rgba(126, 87, 194, 0.3)',
              borderRadius: '2px',
              pointerEvents: 'none',
            }}
          />
        )}
        
        {/* Active drag selection overlay */}
        {isDragging && dragStart !== null && dragEnd !== null && (
          <div
            style={{
              position: 'absolute',
              left: `calc(${Math.min(dragStart, dragEnd) * 100}% + 6px)`,
              width: `${Math.abs(dragEnd - dragStart) * 100}%`,
              top: 0,
              bottom: 0,
              background: 'rgba(126, 87, 194, 0.2)',
              border: '2px solid #7e57c2',
              borderRadius: '2px',
              pointerEvents: 'none',
            }}
          />
        )}
        
        {/* Threshold line */}
        {computedThreshold !== null && computedThreshold <= 1 && (
          <div
            style={{
              position: 'absolute',
              left: `calc(${computedThreshold * 100}% + 6px)`,
              bottom: '6px',
              top: '6px',
              width: '2px',
              background: HISTOGRAM_COLORS.threshold,
              opacity: 0.9,
              pointerEvents: 'none',
              boxShadow: '0 0 4px rgba(229, 57, 53, 0.3)',
            }}
            title={`Threshold: ${computedThreshold.toFixed(3)} (target: ${target?.toFixed(2)})`}
          />
        )}
      </div>
      
      {/* X-axis labels */}
      <div style={{ 
        display: 'flex', 
        justifyContent: 'space-between', 
        fontSize: '8px', 
        color: '#999',
        marginTop: '4px',
        padding: '0 6px',
      }}>
        <span>0</span>
        <span>0.5</span>
        <span>1</span>
      </div>
      
      {/* Target Slider */}
      {availableTargets.length > 1 && onTargetChange && (
        <div style={{ 
          marginTop: '12px', 
          padding: '8px',
          background: '#f8f9fa',
          borderRadius: '6px',
          border: '1px solid #e8e8e8',
        }}>
          <div style={{ 
            display: 'flex', 
            justifyContent: 'space-between', 
            alignItems: 'center',
            marginBottom: '6px',
          }}>
            <span style={{ fontSize: '9px', color: '#666', fontWeight: 500 }}>
              Target Precision
            </span>
            <span style={{ 
              fontSize: '10px', 
              fontWeight: 600,
              color: applicationTarget && target !== applicationTarget ? '#e53935' : color,
            }}>
              {target?.toFixed(2) || '—'}
              {applicationTarget && target !== applicationTarget && (
                <span style={{ fontSize: '8px', color: '#999', marginLeft: '4px' }}>
                  (prod: {applicationTarget.toFixed(2)})
                </span>
              )}
            </span>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
            <span style={{ fontSize: '8px', color: '#999' }}>{targetRange.min}</span>
            <input
              type="range"
              min={targetRange.min}
              max={targetRange.max}
              step={0.01}
              value={target || targetRange.min}
              onChange={(e) => onTargetChange(parseFloat(e.target.value))}
              style={{ 
                flex: 1, 
                height: '4px',
                accentColor: color,
              }}
            />
            <span style={{ fontSize: '8px', color: '#999' }}>{targetRange.max}</span>
          </div>
          <div style={{ 
            display: 'flex', 
            justifyContent: 'space-between', 
            alignItems: 'center',
            marginTop: '6px',
          }}>
            <span style={{ fontSize: '9px', color: '#666' }}>
              Threshold
            </span>
            <span style={{ 
              fontSize: '10px', 
              fontWeight: 600,
              color: HISTOGRAM_COLORS.threshold,
            }}>
              {computedThreshold !== null ? computedThreshold.toFixed(3) : '—'}
            </span>
          </div>
          {/* Reset to production target */}
          {applicationTarget && target !== applicationTarget && (
            <button
              onClick={() => onTargetChange(applicationTarget)}
              style={{
                marginTop: '6px',
                width: '100%',
                padding: '4px 8px',
                fontSize: '9px',
                background: '#fff',
                border: '1px solid #ddd',
                borderRadius: '4px',
                cursor: 'pointer',
                color: '#666',
              }}
            >
              Reset to Production ({applicationTarget.toFixed(2)})
            </button>
          )}
        </div>
      )}
      
      {/* Brush range indicator */}
      {brushRange && (
        <div style={{ 
          fontSize: '9px', 
          color: '#7e57c2', 
          textAlign: 'center',
          marginTop: '4px',
        }}>
          {brushRange.start.toFixed(2)} – {brushRange.end.toFixed(2)}
        </div>
      )}
    </div>
  );
}

// =============================================================================
// Row 3: Case List
// =============================================================================

function CaseListSection({ 
  cases, 
  cptBrushRange,
  icdBrushRange,
  preReasonFilter,
  postReasonFilter,
  onClearFilter,
}) {
  const [page, setPage] = useState(0);
  const [sortConfig, setSortConfig] = useState({ key: 'ml_cpt_confidence', direction: 'desc' });
  
  // Filter cases by all active filters
  const filteredCases = useMemo(() => {
    return cases.filter(c => {
      // CPT brush filter
      if (cptBrushRange) {
        const cptConf = c.ml_cpt_confidence || 0;
        if (cptConf < cptBrushRange.start || cptConf >= cptBrushRange.end) {
          return false;
        }
      }
      
      // ICD brush filter
      if (icdBrushRange) {
        const icdConf = c.ml_icd_confidence || 0;
        if (icdConf < icdBrushRange.start || icdConf >= icdBrushRange.end) {
          return false;
        }
      }
      
      // Pre-prediction reason filter
      if (preReasonFilter) {
        if (c.pre_prediction_process_reason !== preReasonFilter) {
          return false;
        }
      }
      
      // Post-prediction reason filter
      if (postReasonFilter) {
        if (c.post_prediction_process_reason !== postReasonFilter) {
          return false;
        }
      }
      
      return true;
    });
  }, [cases, cptBrushRange, icdBrushRange, preReasonFilter, postReasonFilter]);
  
  // Sort cases with proper string handling
  const sortedCases = useMemo(() => {
    return [...filteredCases].sort((a, b) => {
      let aVal = a[sortConfig.key];
      let bVal = b[sortConfig.key];
      
      // Handle null/undefined values
      if (aVal == null && bVal == null) return 0;
      if (aVal == null) return sortConfig.direction === 'asc' ? -1 : 1;
      if (bVal == null) return sortConfig.direction === 'asc' ? 1 : -1;
      
      // String comparison (case-insensitive)
      if (typeof aVal === 'string' && typeof bVal === 'string') {
        aVal = aVal.toLowerCase();
        bVal = bVal.toLowerCase();
      }
      
      if (aVal < bVal) return sortConfig.direction === 'asc' ? -1 : 1;
      if (aVal > bVal) return sortConfig.direction === 'asc' ? 1 : -1;
      return 0;
    });
  }, [filteredCases, sortConfig]);
  
  // Paginate
  const totalPages = Math.ceil(sortedCases.length / CASES_PER_PAGE);
  const paginatedCases = sortedCases.slice(page * CASES_PER_PAGE, (page + 1) * CASES_PER_PAGE);
  
  // Check if any filter is active
  const hasActiveFilter = cptBrushRange || icdBrushRange || preReasonFilter || postReasonFilter;
  
  // Build filter description
  const filterDescription = useMemo(() => {
    const parts = [];
    if (cptBrushRange) parts.push(`CPT ${cptBrushRange.start.toFixed(2)}–${cptBrushRange.end.toFixed(2)}`);
    if (icdBrushRange) parts.push(`ICD ${icdBrushRange.start.toFixed(2)}–${icdBrushRange.end.toFixed(2)}`);
    if (preReasonFilter) parts.push(`Pre: ${preReasonFilter.substring(0, 20)}${preReasonFilter.length > 20 ? '...' : ''}`);
    if (postReasonFilter) parts.push(`Post: ${postReasonFilter.substring(0, 20)}${postReasonFilter.length > 20 ? '...' : ''}`);
    return parts.join(' • ');
  }, [cptBrushRange, icdBrushRange, preReasonFilter, postReasonFilter]);
  
  // Reset page on filter change
  useEffect(() => {
    setPage(0);
  }, [cptBrushRange, icdBrushRange, preReasonFilter, postReasonFilter]);
  
  const handleSort = (key) => {
    setSortConfig(prev => ({
      key,
      direction: prev.key === key && prev.direction === 'desc' ? 'asc' : 'desc',
    }));
  };
  
  const SortHeader = ({ label, sortKey, width, align = 'left' }) => (
    <th 
      onClick={() => handleSort(sortKey)}
      style={{ 
        width,
        padding: '8px 10px',
        fontSize: '9px',
        fontWeight: 600,
        color: '#666',
        textTransform: 'uppercase',
        cursor: 'pointer',
        userSelect: 'none',
        borderBottom: '1px solid #e0e0e0',
        background: '#fafafa',
        textAlign: align,
      }}
    >
      <div style={{ 
        display: 'flex', 
        alignItems: 'center', 
        justifyContent: align === 'center' ? 'center' : 'flex-start',
        gap: '4px',
      }}>
        {label}
        <span style={{ fontSize: '8px', opacity: sortConfig.key === sortKey ? 1 : 0.3 }}>
          {sortConfig.key === sortKey ? (sortConfig.direction === 'asc' ? '▲' : '▼') : '▼'}
        </span>
      </div>
    </th>
  );
  
  return (
    <div style={{ ...CARD_STYLE, flex: 1, minHeight: 0 }}>
      <div style={{ 
        ...CARD_HEADER_STYLE, 
        display: 'flex', 
        justifyContent: 'space-between',
        alignItems: 'center',
      }}>
        <span>Case List</span>
        <span style={{ fontWeight: 400, fontSize: '9px' }}>
          {filteredCases.length} cases
        </span>
      </div>
      
      {/* Filter indicator */}
      {hasActiveFilter && (
        <div style={{
          padding: '6px 16px',
          background: '#f3e5f5',
          borderBottom: '1px solid #ce93d8',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          fontSize: '10px',
        }}>
          <span>
            <strong>Filtered:</strong> {filterDescription}
            {' '} — {filteredCases.length} cases
          </span>
          <button
            onClick={onClearFilter}
            style={{
              border: 'none',
              background: 'transparent',
              color: '#7e57c2',
              cursor: 'pointer',
              fontSize: '10px',
              fontWeight: 500,
            }}
          >
            Clear all ✕
          </button>
        </div>
      )}
      
      {/* Table */}
      <div style={{ flex: 1, overflow: 'auto' }}>
        <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: '11px' }}>
          <thead style={{ position: 'sticky', top: 0, zIndex: 1 }}>
            <tr>
              <SortHeader label="Case ID" sortKey="order_filler_number" width="11%" />
              <SortHeader label="HS" sortKey="health_system_code" width="5%" align="center" />
              <SortHeader label="SL" sortKey="service_line" width="5%" align="center" />
              <SortHeader label="Category" sortKey="automation_category" width="4%" align="center" />
              <SortHeader label="DOS" sortKey="date_of_service" width="7%" align="center" />
              <SortHeader label="CPT" sortKey="ml_cpt_confidence" width="5%" align="center" />
              <SortHeader label="ICD" sortKey="ml_icd_confidence" width="5%" align="center" />
              <SortHeader label="Pre-Prediction" sortKey="pre_prediction_process_reason" width="20%" />
              <SortHeader label="Post-Prediction" sortKey="post_prediction_process_reason" width="20%" />
              <SortHeader label="Batch" sortKey="_input_file_date" width="7%" align="center" />
            </tr>
          </thead>
          <tbody>
            {paginatedCases.map((c, idx) => (
              <tr 
                key={c.order_filler_number || idx}
                style={{ background: idx % 2 === 0 ? '#fff' : '#fafafa' }}
              >
                <td style={{ padding: '6px 8px', fontFamily: 'monospace', fontSize: '10px' }}>
                  {c.order_filler_number || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', textAlign: 'center', color: '#666', fontWeight: 500 }}>
                  {c.automation_category || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', textAlign: 'center', color: '#666' }}>
                  {c.health_system_code || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', textAlign: 'center', color: '#666' }}>
                  {c.service_line || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', textAlign: 'center', color: '#666' }}>
                  {c.date_of_service || '—'}
                </td>
                <td style={{ padding: '6px 8px', textAlign: 'center' }}>
                  <span style={{ 
                    color: (c.ml_cpt_confidence || 0) >= 0.9 ? '#2e7d32' : '#666',
                    fontWeight: (c.ml_cpt_confidence || 0) >= 0.9 ? 600 : 400,
                    fontFamily: 'ui-monospace, monospace',
                    fontSize: '10px',
                  }}>
                    {(c.ml_cpt_confidence || 0).toFixed(2)}
                  </span>
                </td>
                <td style={{ padding: '6px 8px', textAlign: 'center' }}>
                  <span style={{ 
                    color: (c.ml_icd_confidence || 0) >= 0.9 ? '#2e7d32' : '#666',
                    fontWeight: (c.ml_icd_confidence || 0) >= 0.9 ? 600 : 400,
                    fontFamily: 'ui-monospace, monospace',
                    fontSize: '10px',
                  }}>
                    {(c.ml_icd_confidence || 0).toFixed(2)}
                  </span>
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', color: '#666' }}>
                  {c.pre_prediction_process_reason || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', color: '#666' }}>
                  {c.post_prediction_process_reason || '—'}
                </td>
                <td style={{ padding: '6px 8px', fontSize: '9px', color: '#888', textAlign: 'center' }}>
                  {c._input_file_date || '—'}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      
      {/* Pagination */}
      {totalPages > 1 && (
        <div style={{
          padding: '8px 16px',
          borderTop: '1px solid #e0e0e0',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          background: '#fafafa',
        }}>
          <span style={{ fontSize: '10px', color: '#666' }}>
            {page * CASES_PER_PAGE + 1}–{Math.min((page + 1) * CASES_PER_PAGE, sortedCases.length)} of {sortedCases.length}
          </span>
          <div style={{ display: 'flex', gap: '6px' }}>
            <button
              onClick={() => setPage(p => Math.max(0, p - 1))}
              disabled={page === 0}
              style={{
                padding: '4px 10px',
                border: '1px solid #e0e0e0',
                borderRadius: '4px',
                background: page === 0 ? '#f5f5f5' : '#fff',
                color: page === 0 ? '#bbb' : '#333',
                cursor: page === 0 ? 'not-allowed' : 'pointer',
                fontSize: '10px',
              }}
            >
              ←
            </button>
            <span style={{ fontSize: '10px', color: '#666', display: 'flex', alignItems: 'center', padding: '0 8px' }}>
              {page + 1} / {totalPages}
            </span>
            <button
              onClick={() => setPage(p => Math.min(totalPages - 1, p + 1))}
              disabled={page >= totalPages - 1}
              style={{
                padding: '4px 10px',
                border: '1px solid #e0e0e0',
                borderRadius: '4px',
                background: page >= totalPages - 1 ? '#f5f5f5' : '#fff',
                color: page >= totalPages - 1 ? '#bbb' : '#333',
                cursor: page >= totalPages - 1 ? 'not-allowed' : 'pointer',
                fontSize: '10px',
              }}
            >
              →
            </button>
          </div>
        </div>
      )}
    </div>
  );
}

// =============================================================================
// Main Modal Component
// =============================================================================

export default function PredictionDeepDiveModal({
  isOpen,
  onClose,
  prediction,
  fblCodeset,
  cases,
  totalCases,
  healthSystem,
  serviceLine,
}) {
  const [selectedVersion, setSelectedVersion] = useState(null);
  const [cptTarget, setCptTarget] = useState(null); // User-adjustable target
  const [icdTarget, setIcdTarget] = useState(null);
  const [cptBrushRange, setCptBrushRange] = useState(null);
  const [icdBrushRange, setIcdBrushRange] = useState(null);
  const [preReasonFilter, setPreReasonFilter] = useState(null);
  const [postReasonFilter, setPostReasonFilter] = useState(null);
  
  // Extract automation category from first case
  const automationCategory = useMemo(() => {
    return cases?.[0]?.automation_category || null;
  }, [cases]);
  
  // Fetch thresholds - include automation category
  const { data: thresholdsData } = useThresholds(
    { hs: healthSystem, sl: serviceLine, category: automationCategory },
    { enabled: isOpen && Boolean(healthSystem && serviceLine) }
  );
  
  // Debug: Log threshold data when modal opens
  useEffect(() => {
    if (isOpen && thresholdsData) {
      console.log('[DeepDive] Raw thresholdsData:', thresholdsData);
      console.log('[DeepDive] automationCategory:', automationCategory);
      console.log('[DeepDive] healthSystem:', healthSystem, 'serviceLine:', serviceLine);
      
      thresholdsData.data?.forEach((row, i) => {
        console.log(`[DeepDive] Row ${i}:`, {
          label_type: row.label_type,
          category: row.category,
          thresholds_struct: row.thresholds_struct,
        });
        
        // Parse and log the struct
        try {
          const struct = typeof row.thresholds_struct === 'string' 
            ? JSON.parse(row.thresholds_struct) 
            : row.thresholds_struct;
          console.log(`[DeepDive] Row ${i} parsed struct:`, struct);
        } catch (e) {
          console.error(`[DeepDive] Row ${i} parse error:`, e);
        }
      });
    }
  }, [isOpen, thresholdsData, automationCategory, healthSystem, serviceLine]);
  
  // Parse thresholds by label_type (cpt/icd)
  const thresholds = useMemo(() => {
    if (!thresholdsData?.data) return { cpt: null, icd: null };
    
    const cptRow = thresholdsData.data.find(r => r.label_type?.toLowerCase() === 'cpt');
    const icdRow = thresholdsData.data.find(r => r.label_type?.toLowerCase() === 'icd');
    
    const parseStruct = (row) => {
      if (!row?.thresholds_struct) return null;
      try {
        return typeof row.thresholds_struct === 'string' 
          ? JSON.parse(row.thresholds_struct) 
          : row.thresholds_struct;
      } catch (e) {
        console.error('Failed to parse thresholds_struct:', e);
        return null;
      }
    };
    
    return {
      cpt: parseStruct(cptRow),
      icd: parseStruct(icdRow),
    };
  }, [thresholdsData]);
  
  // Get latest version (highest version number)
  const latestVersion = useMemo(() => {
    const versions = new Set();
    thresholds.cpt?.thresholds_by_version?.forEach(v => versions.add(v.threshold_version));
    thresholds.icd?.thresholds_by_version?.forEach(v => versions.add(v.threshold_version));
    return Array.from(versions).sort((a, b) => {
      // Parse version strings like "v3.2" → 3.2
      const parseVer = (v) => parseFloat(v.replace(/^v/, '')) || 0;
      return parseVer(b) - parseVer(a);
    })[0] || null;
  }, [thresholds]);
  
  // Set default version to latest
  useEffect(() => {
    if (!selectedVersion && latestVersion) {
      setSelectedVersion(latestVersion);
    }
  }, [latestVersion, selectedVersion]);
  
  // Version options (sorted descending)
  const versionOptions = useMemo(() => {
    const versions = new Set();
    thresholds.cpt?.thresholds_by_version?.forEach(v => versions.add(v.threshold_version));
    thresholds.icd?.thresholds_by_version?.forEach(v => versions.add(v.threshold_version));
    return Array.from(versions).sort((a, b) => {
      const parseVer = (v) => parseFloat(v.replace(/^v/, '')) || 0;
      return parseVer(b) - parseVer(a);
    });
  }, [thresholds]);
  
  // Get application targets from threshold data
  const applicationTargets = useMemo(() => {
    const cptTargets = thresholds.cpt?.application_targets || [];
    const icdTargets = thresholds.icd?.application_targets || [];
    
    // Find matching targets for this tenant/category
    const findTarget = (targets, labelType) => {
      const match = targets.find(t => t.label_type === labelType || t.action === labelType);
      return match ? parseFloat(match.target) : null;
    };
    
    return {
      cpt: findTarget(cptTargets, 'cpt'),
      icd: findTarget(icdTargets, 'icd'),
    };
  }, [thresholds]);
  
  // Initialize target sliders from application targets
  useEffect(() => {
    if (applicationTargets.cpt && cptTarget === null) {
      setCptTarget(applicationTargets.cpt);
    }
    if (applicationTargets.icd && icdTarget === null) {
      setIcdTarget(applicationTargets.icd);
    }
  }, [applicationTargets, cptTarget, icdTarget]);
  
  // Extract confidence arrays
  const cptConfidences = useMemo(() => 
    cases.filter(c => c.ml_cpt_confidence != null).map(c => Number(c.ml_cpt_confidence)),
    [cases]
  );
  
  const icdConfidences = useMemo(() => 
    cases.filter(c => c.ml_icd_confidence != null).map(c => Number(c.ml_icd_confidence)),
    [cases]
  );
  
  // Aggregate reasons
  const preReasons = useMemo(() => {
    const reasons = {};
    cases.forEach(c => {
      if (c.pre_prediction_process_reason) {
        reasons[c.pre_prediction_process_reason] = (reasons[c.pre_prediction_process_reason] || 0) + 1;
      }
    });
    return reasons;
  }, [cases]);
  
  const postReasons = useMemo(() => {
    const reasons = {};
    cases.forEach(c => {
      if (c.post_prediction_process_reason) {
        reasons[c.post_prediction_process_reason] = (reasons[c.post_prediction_process_reason] || 0) + 1;
      }
    });
    return reasons;
  }, [cases]);
  
  // Filter handlers
  const handleCptBrush = useCallback((range) => {
    setCptBrushRange(prev => 
      prev?.start === range.start && prev?.end === range.end ? null : range
    );
  }, []);
  
  const handleIcdBrush = useCallback((range) => {
    setIcdBrushRange(prev => 
      prev?.start === range.start && prev?.end === range.end ? null : range
    );
  }, []);
  
  const handlePreReasonClick = useCallback((reason) => {
    setPreReasonFilter(prev => prev === reason ? null : reason);
  }, []);
  
  const handlePostReasonClick = useCallback((reason) => {
    setPostReasonFilter(prev => prev === reason ? null : reason);
  }, []);
  
  const handleClearAllFilters = useCallback(() => {
    setCptBrushRange(null);
    setIcdBrushRange(null);
    setPreReasonFilter(null);
    setPostReasonFilter(null);
  }, []);
  
  // Close on escape
  useEffect(() => {
    const handleEscape = (e) => {
      if (e.key === 'Escape') onClose();
    };
    if (isOpen) {
      document.addEventListener('keydown', handleEscape);
      document.body.style.overflow = 'hidden';
    }
    return () => {
      document.removeEventListener('keydown', handleEscape);
      document.body.style.overflow = '';
    };
  }, [isOpen, onClose]);
  
  if (!isOpen) return null;
  
  return createPortal(
    <div 
      className="modal-overlay-lg"
      onClick={onClose}
      style={{
        position: 'fixed',
        inset: 0,
        background: 'rgba(0, 0, 0, 0.5)',
        zIndex: 9999,
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        padding: '24px',
      }}
    >
      <div 
        className="modal-container-lg"
        onClick={(e) => e.stopPropagation()}
        style={{
          background: '#fff',
          borderRadius: '8px',
          width: '95%',
          maxWidth: '1200px',
          height: '90%',
          maxHeight: '850px',
          display: 'flex',
          flexDirection: 'column',
          overflow: 'hidden',
          boxShadow: '0 16px 48px rgba(0,0,0,0.2)',
        }}
      >
        {/* Modal Header - matches tile header style exactly */}
        <div 
          className="modal-header-lg"
          style={{
            padding: '0 12px',
            height: '42px',
            minHeight: '42px',
            background: 'color-mix(in srgb, var(--cmx-purple, #7e57c2) 8%, white)',
            borderBottom: '1px solid color-mix(in srgb, var(--cmx-purple, #7e57c2) 15%, transparent)',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            flexShrink: 0,
          }}
        >
          <div style={{ 
            display: 'flex', 
            alignItems: 'center', 
            gap: '8px',
            fontWeight: 600,
            fontSize: '0.9rem',
            color: 'var(--ink, #333)',
          }}>
            Prediction Deep Dive
            <span style={{ 
              fontSize: '11px', 
              fontWeight: 400,
              color: '#888',
              padding: '2px 8px',
              background: '#f5f5f5',
              borderRadius: '10px',
            }}>
              {fmt(cases.length)} cases
            </span>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
            {/* Download Button */}
            <button
              className="btn btn-sm btn-icon-border"
              onClick={() => downloadCasesAsCSV(cases, fblCodeset, prediction)}
              title="Download all cases as CSV"
              style={{
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
              }}
            >
              <i className="bi bi-download"></i>
            </button>
            {/* Close Button */}
            <button
              onClick={onClose}
              style={{
                border: 'none',
                background: 'transparent',
                color: '#666',
                width: '28px',
                height: '28px',
                borderRadius: '4px',
                cursor: 'pointer',
                fontSize: '16px',
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
              }}
            >
              ✕
            </button>
          </div>
        </div>
        
        {/* Modal Body */}
        <div style={{ 
          flex: 1, 
          padding: '20px',
          display: 'flex',
          flexDirection: 'column',
          gap: '16px',
          overflow: 'hidden',
          background: '#fff',
        }}>
          {/* Row 1: Codeset Comparison */}
          <div style={{ 
            display: 'flex', 
            alignItems: 'stretch',
            gap: '0',
            flexShrink: 0,
          }}>
            <CodesetCard
              title="Hospital Submitted (FBL)"
              cpt={fblCodeset?.cpt}
              icd={fblCodeset?.icd}
            />
            <Arrow />
            <CodesetCard
              title="CMX Predicted"
              cpt={prediction?.cmx_cpt}
              icd={prediction?.cmx_icd}
              accentColor="#7e57c2"
            />
            <Arrow />
            <MatchResultCard
              matchType={prediction?.matchType}
              caseCount={cases.length}
              totalCases={totalCases}
            />
          </div>
          
          {/* Row 2: Reasons & Confidence */}
          <div style={{ 
            display: 'flex', 
            gap: '16px',
            flexShrink: 0,
          }}>
            <ProcessingReasonsCard
              title="Pre-Prediction"
              reasons={preReasons}
              color="#DBACFF"
              onBarClick={handlePreReasonClick}
              selectedReason={preReasonFilter}
            />
            <ConfidenceCard
              cptConfidences={cptConfidences}
              icdConfidences={icdConfidences}
              thresholds={thresholds}
              selectedVersion={selectedVersion}
              onVersionChange={setSelectedVersion}
              versionOptions={versionOptions}
              cptTarget={cptTarget}
              icdTarget={icdTarget}
              onCptTargetChange={setCptTarget}
              onIcdTargetChange={setIcdTarget}
              applicationTargets={applicationTargets}
              onCptBrush={handleCptBrush}
              onIcdBrush={handleIcdBrush}
              cptBrushRange={cptBrushRange}
              icdBrushRange={icdBrushRange}
            />
            <ProcessingReasonsCard
              title="Post-Prediction"
              reasons={postReasons}
              color="#DBACFF"
              onBarClick={handlePostReasonClick}
              selectedReason={postReasonFilter}
            />
          </div>
          
          {/* Row 3: Case List */}
          <CaseListSection
            cases={cases}
            cptBrushRange={cptBrushRange}
            icdBrushRange={icdBrushRange}
            preReasonFilter={preReasonFilter}
            postReasonFilter={postReasonFilter}
            onClearFilter={handleClearAllFilters}
          />
        </div>
      </div>
    </div>,
    document.body
  );
}
