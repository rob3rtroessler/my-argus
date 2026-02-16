/**
 * IngestionSummaryTable - React Grid-based table for FBL ingestion data
 * 
 * Features:
 * - Two-line header with conceptual section groupings
 * - CSS Grid for perfect column alignment
 * - MiniChainVis for timeline visualization per row
 * - Clickable breakdown cells
 * - Placeholder columns for Denials and Coding Quality
 */
import React, { useState, useCallback, useMemo } from 'react';
import { format } from 'd3';
import MiniChainVis from './MiniChainVis';

const fmt = format(',');

// =============================================================================
// Configuration & Colors
// =============================================================================

const COLORS = {
  // Case status
  auto: '#336B7F',
  manual: '#BE9E90',
  
  // Service lines
  radiology: { bg: '#e3f2fd', border: '#bbdefb', text: '#1976d2' },
  pathology: { bg: '#fce4ec', border: '#f8bbd0', text: '#c2185b' },
  default: { bg: '#f5f5f5', border: '#e0e0e0', text: '#616161' },
  
  // Match quality
  full: '#4caf50',
  partial: '#ff9800', 
  miss: '#f44336',
  
  // Highlights
  opportunity: 'rgba(126, 87, 194, 0.12)',  // Manual Full
  revision: 'rgba(255, 152, 0, 0.12)',      // Auto Miss
  
  // UI
  headerBg: '#f8f9fa',
  rowHover: '#fafafa',
  border: '#e9ecef',
  text: '#333',
  textMuted: '#666',
  placeholder: '#ccc',
};

// Column definitions - Timeline is fixed width (max 250px), rest expands
const COLUMNS = {
  timeline: { width: 'minmax(150px, 250px)' },  // Fixed max width
  hs: { width: '52px' },
  sl: { width: '44px' },
  volume: { width: '90px' },
  autoPct: { width: '50px' },
  // Automated breakdown
  autoTot: { width: '44px' },
  autoFull: { width: '44px' },
  autoPart: { width: '44px' },
  autoMiss: { width: '44px' },
  // Manual breakdown
  manTot: { width: '44px' },
  manFull: { width: '44px' },
  manPart: { width: '44px' },
  manMiss: { width: '44px' },
  // Denials (placeholder)
  denGen: { width: '44px' },
  denCoding: { width: '44px' },
  // Coding Quality (placeholder)
  cqVol: { width: '40px' },
  cqF1: { width: '36px' },
  cqPrec: { width: '36px' },
  cqRec: { width: '36px' },
  // Spacer to fill remaining width
  spacer: { width: '1fr' },
};

// Grid template from columns
const GRID_TEMPLATE = Object.values(COLUMNS).map(c => c.width).join(' ');

// =============================================================================
// Sub-components
// =============================================================================

// Pill component for HS/SL
const Pill = ({ children, colors }) => (
  <span style={{
    display: 'inline-flex',
    alignItems: 'center',
    justifyContent: 'center',
    padding: '2px 6px',
    borderRadius: '6px',
    fontSize: '10px',
    fontWeight: 600,
    background: colors.bg,
    border: `1px solid ${colors.border}`,
    color: colors.text,
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
    maxWidth: '100%',
  }}>
    {children}
  </span>
);

// Clickable cell for breakdown numbers
const BreakdownCell = ({ 
  value, 
  isHighlight = false, 
  highlightColor = null,
  onClick,
  onHover,
  onLeave,
}) => {
  const hasValue = value > 0;
  
  return (
    <div
      onClick={hasValue ? onClick : undefined}
      onMouseEnter={hasValue ? onHover : undefined}
      onMouseLeave={onLeave}
      style={{
        display: 'flex',
        alignItems: 'center',
        justifyContent: 'center',
        padding: '4px 2px',
        borderRadius: '4px',
        fontSize: '11px',
        fontWeight: isHighlight && hasValue ? 600 : 400,
        cursor: hasValue ? 'pointer' : 'default',
        background: isHighlight && hasValue ? highlightColor : 'transparent',
        color: hasValue ? (isHighlight ? (highlightColor === COLORS.opportunity ? '#7e57c2' : '#e65100') : COLORS.text) : COLORS.placeholder,
        transition: 'background 0.15s ease',
      }}
    >
      {hasValue ? fmt(value) : '—'}
    </div>
  );
};

// Volume bar with label
const VolumeBar = ({ total, maxVolume }) => {
  const ratio = maxVolume > 0 ? Math.min(1, total / maxVolume) : 0;
  
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
      <div style={{
        width: '40px',
        height: '6px',
        borderRadius: '3px',
        background: '#eef2f7',
        overflow: 'hidden',
      }}>
        <div style={{
          width: `${ratio * 100}%`,
          height: '100%',
          background: '#9aa0a6',
          borderRadius: '3px',
        }} />
      </div>
      <span style={{ fontSize: '10px', color: COLORS.textMuted, minWidth: '35px' }}>
        {fmt(total)}
      </span>
    </div>
  );
};

// Automation percentage donut (tiny)
const AutoDonut = ({ autoPct }) => {
  const size = 20;
  const strokeWidth = 4;
  const radius = (size - strokeWidth) / 2;
  const circumference = 2 * Math.PI * radius;
  const autoOffset = circumference * (1 - autoPct / 100);
  
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
      <svg width={size} height={size} style={{ transform: 'rotate(-90deg)' }}>
        <circle
          cx={size / 2}
          cy={size / 2}
          r={radius}
          fill="none"
          stroke={COLORS.manual}
          strokeWidth={strokeWidth}
        />
        <circle
          cx={size / 2}
          cy={size / 2}
          r={radius}
          fill="none"
          stroke={COLORS.auto}
          strokeWidth={strokeWidth}
          strokeDasharray={circumference}
          strokeDashoffset={autoOffset}
        />
      </svg>
      <span style={{ fontSize: '10px', color: COLORS.auto, fontWeight: 500 }}>
        {Math.round(autoPct)}%
      </span>
    </div>
  );
};

// Placeholder cell
const PlaceholderCell = () => (
  <div style={{
    display: 'flex',
    alignItems: 'center',
    justifyContent: 'center',
    fontSize: '10px',
    color: COLORS.placeholder,
  }}>
    —
  </div>
);

// =============================================================================
// Main Component
// =============================================================================

export default function IngestionSummaryTable({
  data = [],
  selectedBatches = {},
  onBatchToggle,
  onCellClick,
  onHoverInfo,
}) {
  const [hoveredRow, setHoveredRow] = useState(null);
  
  // Compute global date extent and max count for consistent scaling
  const { dateExtent, maxCount, maxVolume } = useMemo(() => {
    let allDates = [];
    let maxC = 1;
    let maxV = 1;
    
    data.forEach(module => {
      module.batches.forEach(b => {
        allDates.push(b.batchDate);
        if (b.total_count > maxC) maxC = b.total_count;
      });
      
      // Calculate selected totals for volume comparison
      const selected = selectedBatches[module.module] || new Set();
      const total = module.batches
        .filter(b => selected.size === 0 || selected.has(b.date))
        .reduce((sum, b) => sum + b.total_count, 0);
      if (total > maxV) maxV = total;
    });
    
    const extent = allDates.length > 0 
      ? [Math.min(...allDates), Math.max(...allDates)]
      : [new Date(), new Date()];
    
    return { dateExtent: extent, maxCount: maxC, maxVolume: maxV };
  }, [data, selectedBatches]);
  
  // Compute totals for a module based on selection
  const getModuleTotals = useCallback((module) => {
    const selected = selectedBatches[module.module] || new Set();
    const batches = selected.size === 0 
      ? module.batches 
      : module.batches.filter(b => selected.has(b.date));
    
    return batches.reduce((acc, b) => ({
      total: acc.total + (b.total_count || 0),
      auto_total: acc.auto_total + (b.auto_total || 0),
      auto_full: acc.auto_full + (b.auto_full || 0),
      auto_partial: acc.auto_partial + (b.auto_partial || 0),
      auto_miss: acc.auto_miss + (b.auto_miss || 0),
      manual_total: acc.manual_total + (b.manual_total || 0),
      manual_full: acc.manual_full + (b.manual_full || 0),
      manual_partial: acc.manual_partial + (b.manual_partial || 0),
      manual_miss: acc.manual_miss + (b.manual_miss || 0),
    }), {
      total: 0, auto_total: 0, auto_full: 0, auto_partial: 0, auto_miss: 0,
      manual_total: 0, manual_full: 0, manual_partial: 0, manual_miss: 0,
    });
  }, [selectedBatches]);
  
  // Get service line colors
  const getSlColors = (sl) => {
    if (sl === 'Radiology') return COLORS.radiology;
    if (sl === 'Pathology') return COLORS.pathology;
    return COLORS.default;
  };
  
  // Get service line abbreviation
  const getSlAbbrev = (sl) => {
    if (sl === 'Radiology') return 'Rad';
    if (sl === 'Pathology') return 'Path';
    return sl?.substring(0, 4) || '—';
  };
  
  // Handle cell click
  const handleCellClick = useCallback((module, caseStatus, matchType, sortBy) => {
    const selected = selectedBatches[module.module] || new Set();
    const batchDates = selected.size > 0 ? Array.from(selected) : module.batches.map(b => b.date);
    
    onCellClick?.({
      hs: module.hs,
      sl: module.sl,
      batch_dates: batchDates,
      case_status: caseStatus,
      match_type: matchType,
      sort_by: sortBy,
    });
  }, [selectedBatches, onCellClick]);
  
  // Handle batch hover
  const handleBatchHover = useCallback((module, batch) => {
    const autoPct = batch.total_count > 0 
      ? Math.round((batch.auto_total / batch.total_count) * 100) 
      : 0;
    
    onHoverInfo?.({
      hs: module.hs,
      sl: module.sl,
      date: batch.batchDate,
      total: batch.total_count,
      autoCount: batch.auto_total,
      autoPct,
      autoFull: batch.auto_full,
      autoPartial: batch.auto_partial,
      autoMiss: batch.auto_miss,
      manualFull: batch.manual_full,
      manualPartial: batch.manual_partial,
      manualMiss: batch.manual_miss,
    });
  }, [onHoverInfo]);
  
  if (data.length === 0) {
    return (
      <div style={{ 
        display: 'flex', 
        alignItems: 'center', 
        justifyContent: 'center', 
        height: '100%',
        color: COLORS.textMuted,
      }}>
        No data available
      </div>
    );
  }
  
  return (
    <div style={{ 
      display: 'flex', 
      flexDirection: 'column', 
      height: '100%',
      fontSize: '12px',
      fontFamily: 'Inter, -apple-system, sans-serif',
    }}>
      {/* ===== HEADER ===== */}
      <div style={{ 
        position: 'sticky', 
        top: 0, 
        zIndex: 10,
        background: COLORS.headerBg,
        borderBottom: `1px solid ${COLORS.border}`,
      }}>
        {/* Header Row 1: Conceptual Sections */}
        <div style={{
          display: 'grid',
          gridTemplateColumns: `
            minmax(150px, 250px)
            96px 
            140px 
            176px 
            176px 
            88px 
            148px
            1fr
          `,
          borderBottom: `1px solid ${COLORS.border}`,
        }}>
          <div style={{ ...headerCellStyle, borderRight: `1px dashed ${COLORS.border}` }}>
            <i className="bi bi-calendar3" style={{ marginRight: '6px', fontSize: '11px', color: '#888' }} />
            Timeline
          </div>
          <div style={{ ...headerCellStyle, borderRight: `1px dashed ${COLORS.border}` }}>
            Module
          </div>
          <div style={{ ...headerCellStyle, borderRight: `1px dashed ${COLORS.border}` }}>
            Volume
          </div>
          <div style={{ 
            ...headerCellStyle, 
            background: 'rgba(51, 107, 127, 0.08)',
            borderRight: `1px dashed ${COLORS.border}`,
          }}>
            <span style={{ 
              width: '8px', height: '8px', borderRadius: '50%', 
              background: COLORS.auto, marginRight: '6px' 
            }} />
            <span style={{ color: COLORS.auto, fontWeight: 600 }}>Automated</span>
          </div>
          <div style={{ 
            ...headerCellStyle, 
            background: 'rgba(190, 158, 144, 0.12)',
            borderRight: `1px dashed ${COLORS.border}`,
          }}>
            <span style={{ 
              width: '8px', height: '8px', borderRadius: '50%', 
              background: COLORS.manual, marginRight: '6px' 
            }} />
            <span style={{ color: '#8B6F61', fontWeight: 600 }}>Manual</span>
          </div>
          <div style={{ ...headerCellStyle, background: '#f5f5f5', borderRight: `1px dashed ${COLORS.border}` }}>
            Denials
          </div>
          <div style={{ ...headerCellStyle, background: 'rgba(126, 87, 194, 0.06)', borderRight: `1px dashed ${COLORS.border}` }}>
            Coding Quality
          </div>
          <div style={{ ...headerCellStyle }}></div>
        </div>
        
        {/* Header Row 2: Column Labels */}
        <div style={{
          display: 'grid',
          gridTemplateColumns: GRID_TEMPLATE,
          fontSize: '9px',
          textTransform: 'uppercase',
          letterSpacing: '0.03em',
          color: COLORS.textMuted,
        }}>
          {/* Timeline */}
          <div style={subHeaderStyle}></div>
          {/* Module */}
          <div style={subHeaderStyle}>HS</div>
          <div style={subHeaderStyle}>SL</div>
          {/* Volume */}
          <div style={subHeaderStyle}>Cases</div>
          <div style={subHeaderStyle}>Auto%</div>
          {/* Automated */}
          <div style={{ ...subHeaderStyle, background: 'rgba(51, 107, 127, 0.04)' }}>Tot</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(51, 107, 127, 0.04)' }}>Full</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(51, 107, 127, 0.04)' }}>Part</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(51, 107, 127, 0.04)', color: '#ff5722' }}>Miss</div>
          {/* Manual */}
          <div style={{ ...subHeaderStyle, background: 'rgba(190, 158, 144, 0.08)' }}>Tot</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(190, 158, 144, 0.08)', color: '#7e57c2' }}>Full</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(190, 158, 144, 0.08)' }}>Part</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(190, 158, 144, 0.08)' }}>Miss</div>
          {/* Denials */}
          <div style={{ ...subHeaderStyle, background: '#fafafa' }}>Gen</div>
          <div style={{ ...subHeaderStyle, background: '#fafafa' }}>Coding</div>
          {/* Coding Quality */}
          <div style={{ ...subHeaderStyle, background: 'rgba(126, 87, 194, 0.03)' }}>Vol</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(126, 87, 194, 0.03)' }}>F1</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(126, 87, 194, 0.03)' }}>Prec</div>
          <div style={{ ...subHeaderStyle, background: 'rgba(126, 87, 194, 0.03)' }}>Rec</div>
          {/* Spacer */}
          <div style={subHeaderStyle}></div>
        </div>
      </div>
      
      {/* ===== DATA ROWS ===== */}
      <div style={{ flex: 1, overflowY: 'auto', overflowX: 'hidden' }}>
        {data.map(module => {
          const totals = getModuleTotals(module);
          const autoPct = totals.total > 0 ? (totals.auto_total / totals.total) * 100 : 0;
          const isHovered = hoveredRow === module.module;
          
          return (
            <div
              key={module.module}
              style={{
                display: 'grid',
                gridTemplateColumns: GRID_TEMPLATE,
                alignItems: 'center',
                minHeight: '36px',
                borderBottom: `1px solid ${COLORS.border}`,
                background: isHovered ? COLORS.rowHover : 'white',
                transition: 'background 0.1s ease',
              }}
              onMouseEnter={() => setHoveredRow(module.module)}
              onMouseLeave={() => setHoveredRow(null)}
            >
              {/* Timeline */}
              <div style={{ padding: '2px 4px' }}>
                <MiniChainVis
                  batches={module.batches}
                  selectedBatches={selectedBatches[module.module] || new Set()}
                  maxCount={maxCount}
                  dateExtent={dateExtent}
                  onBatchToggle={(date) => onBatchToggle?.(module.module, date)}
                  onBatchHover={(batch) => handleBatchHover(module, batch)}
                  onBatchLeave={() => onHoverInfo?.(null)}
                />
              </div>
              
              {/* Module: HS */}
              <div style={dataCellStyle}>
                <Pill colors={{ bg: '#e8f4f8', border: 'rgba(51, 107, 127, 0.3)', text: COLORS.auto }}>
                  {module.hs || '—'}
                </Pill>
              </div>
              
              {/* Module: SL */}
              <div style={dataCellStyle}>
                <Pill colors={getSlColors(module.sl)}>
                  {getSlAbbrev(module.sl)}
                </Pill>
              </div>
              
              {/* Volume: Cases */}
              <div style={dataCellStyle}>
                <VolumeBar total={totals.total} maxVolume={maxVolume} />
              </div>
              
              {/* Volume: Auto% */}
              <div style={dataCellStyle}>
                <AutoDonut autoPct={autoPct} />
              </div>
              
              {/* Automated: Tot, Full, Part, Miss */}
              <div style={{ ...dataCellStyle, background: 'rgba(51, 107, 127, 0.02)' }}>
                <BreakdownCell 
                  value={totals.auto_total}
                  onClick={() => handleCellClick(module, 'Automated', null, 'auto_total')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(51, 107, 127, 0.02)' }}>
                <BreakdownCell 
                  value={totals.auto_full}
                  onClick={() => handleCellClick(module, 'Automated', 'full', 'auto_full')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(51, 107, 127, 0.02)' }}>
                <BreakdownCell 
                  value={totals.auto_partial}
                  onClick={() => handleCellClick(module, 'Automated', 'partial', 'auto_partial')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(51, 107, 127, 0.02)' }}>
                <BreakdownCell 
                  value={totals.auto_miss}
                  isHighlight
                  highlightColor={COLORS.revision}
                  onClick={() => handleCellClick(module, 'Automated', 'miss', 'auto_miss')}
                />
              </div>
              
              {/* Manual: Tot, Full, Part, Miss */}
              <div style={{ ...dataCellStyle, background: 'rgba(190, 158, 144, 0.04)' }}>
                <BreakdownCell 
                  value={totals.manual_total}
                  onClick={() => handleCellClick(module, 'Manual', null, 'manual_total')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(190, 158, 144, 0.04)' }}>
                <BreakdownCell 
                  value={totals.manual_full}
                  isHighlight
                  highlightColor={COLORS.opportunity}
                  onClick={() => handleCellClick(module, 'Manual', 'full', 'manual_full')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(190, 158, 144, 0.04)' }}>
                <BreakdownCell 
                  value={totals.manual_partial}
                  onClick={() => handleCellClick(module, 'Manual', 'partial', 'manual_partial')}
                />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(190, 158, 144, 0.04)' }}>
                <BreakdownCell 
                  value={totals.manual_miss}
                  onClick={() => handleCellClick(module, 'Manual', 'miss', 'manual_miss')}
                />
              </div>
              
              {/* Denials: Gen, Coding (placeholder) */}
              <div style={{ ...dataCellStyle, background: '#fafafa' }}>
                <PlaceholderCell />
              </div>
              <div style={{ ...dataCellStyle, background: '#fafafa' }}>
                <PlaceholderCell />
              </div>
              
              {/* Coding Quality: Vol, F1, Prec, Rec (placeholder) */}
              <div style={{ ...dataCellStyle, background: 'rgba(126, 87, 194, 0.02)' }}>
                <PlaceholderCell />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(126, 87, 194, 0.02)' }}>
                <PlaceholderCell />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(126, 87, 194, 0.02)' }}>
                <PlaceholderCell />
              </div>
              <div style={{ ...dataCellStyle, background: 'rgba(126, 87, 194, 0.02)' }}>
                <PlaceholderCell />
              </div>
              {/* Spacer */}
              <div style={dataCellStyle}></div>
            </div>
          );
        })}
      </div>
    </div>
  );
}

// =============================================================================
// Styles
// =============================================================================

const headerCellStyle = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  padding: '8px 4px',
  fontSize: '11px',
  fontWeight: 600,
  color: '#555',
  textTransform: 'uppercase',
  letterSpacing: '0.02em',
};

const subHeaderStyle = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  padding: '4px 2px',
  fontWeight: 500,
};

const dataCellStyle = {
  display: 'flex',
  alignItems: 'center',
  justifyContent: 'center',
  padding: '2px 4px',
  minHeight: '32px',
};

