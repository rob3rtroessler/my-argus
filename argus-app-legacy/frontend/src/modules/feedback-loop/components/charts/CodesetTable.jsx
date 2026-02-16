/**
 * CodesetTable - Sortable table for CPT+ICD codeset combinations
 * 
 * Displays the top codesets with FULL breakdown:
 * - Automated: Full / Partial / Miss
 * - Manual: Full / Partial / Miss
 * 
 * Visual mini-bars show the distribution, letting users instantly see
 * automation opportunities (manual full matches).
 */
import React, { useState, useMemo, useCallback } from 'react';
import { format } from 'd3';

const fmt = format(',');
const fmtPct = format('.0%');

// Colors for match types
const COLORS = {
  full: '#4caf50',      // Green - good match
  partial: '#ff9800',   // Orange - partial match
  miss: '#f44336',      // Red - miss
  auto: '#2196f3',      // Blue - automated
  manual: '#9c27b0',    // Purple - manual opportunity
};

// Mini stacked bar for breakdown visualization
const BreakdownBar = ({ full = 0, partial = 0, miss = 0, total = 0, height = 8, isManual = false }) => {
  if (total === 0) return <span style={{ color: '#ccc', fontSize: '10px' }}>—</span>;
  
  const fullPct = (full / total) * 100;
  const partialPct = (partial / total) * 100;
  const missPct = (miss / total) * 100;
  
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
      <div 
        style={{
          display: 'flex',
          width: '50px',
          height: `${height}px`,
          borderRadius: '2px',
          overflow: 'hidden',
          background: '#eee',
        }}
        title={`Full: ${full} (${fullPct.toFixed(1)}%) | Partial: ${partial} (${partialPct.toFixed(1)}%) | Miss: ${miss} (${missPct.toFixed(1)}%)`}
      >
        {full > 0 && (
          <div style={{ 
            width: `${fullPct}%`, 
            background: COLORS.full,
            opacity: isManual ? 1 : 0.7,
          }} />
        )}
        {partial > 0 && (
          <div style={{ 
            width: `${partialPct}%`, 
            background: COLORS.partial,
            opacity: isManual ? 1 : 0.7,
          }} />
        )}
        {miss > 0 && (
          <div style={{ 
            width: `${missPct}%`, 
            background: COLORS.miss,
            opacity: isManual ? 1 : 0.7,
          }} />
        )}
      </div>
      <span style={{ 
        fontSize: '10px', 
        color: '#666', 
        minWidth: '24px',
        fontFamily: 'ui-monospace, monospace',
      }}>
        {total}
      </span>
    </div>
  );
};

// Opportunity indicator - shows how valuable this codeset is for automation
const OpportunityIndicator = ({ manualFull, autoTotal, totalCount }) => {
  if (totalCount === 0) return null;
  
  const opportunityPct = (manualFull / totalCount) * 100;
  const automationPct = (autoTotal / totalCount) * 100;
  
  // Color based on opportunity level
  let color = '#ccc';
  let icon = 'dash';
  let label = '';
  
  if (opportunityPct >= 30) {
    color = '#4caf50';  // Strong opportunity
    icon = 'star-fill';
    label = 'High';
  } else if (opportunityPct >= 15) {
    color = '#ff9800';  // Moderate opportunity
    icon = 'star-half';
    label = 'Med';
  } else if (manualFull > 0) {
    color = '#2196f3';  // Some opportunity
    icon = 'star';
    label = 'Low';
  } else if (automationPct >= 80) {
    color = '#9e9e9e';  // Already automated
    icon = 'check-circle';
    label = 'Done';
  }
  
  return (
    <div 
      style={{ 
        display: 'flex', 
        alignItems: 'center', 
        gap: '3px',
        color,
        fontSize: '10px',
        fontWeight: 500,
      }}
      title={`${manualFull} manual full matches (${opportunityPct.toFixed(1)}% of total) | ${autoTotal} automated (${automationPct.toFixed(1)}%)`}
    >
      <i className={`bi bi-${icon}`} style={{ fontSize: '11px' }} />
      <span>{label}</span>
    </div>
  );
};

export default function CodesetTable({
  data = [],
  selectedRow = null,
  onRowClick,
  onRowHover,
  onRowLeave,
  totalCount = 0,
}) {
  const [sortKey, setSortKey] = useState('manual_full');
  const [sortDir, setSortDir] = useState('desc');
  const [hoveredRow, setHoveredRow] = useState(null);

  // Process and sort data
  const sortedData = useMemo(() => {
    if (!data.length) return [];
    
    // Process rows with computed fields
    const processed = data.map((row, idx) => ({
      ...row,
      // Ensure all breakdown fields exist
      auto_total: row.auto_total || 0,
      auto_full: row.auto_full || 0,
      auto_partial: row.auto_partial || 0,
      auto_miss: row.auto_miss || 0,
      manual_total: row.manual_total || 0,
      manual_full: row.manual_full || 0,
      manual_partial: row.manual_partial || 0,
      manual_miss: row.manual_miss || 0,
      total_count: row.total_count || row.count || 0,
      // Computed opportunity score
      opportunity_score: (row.manual_full || 0) / Math.max(row.total_count || row.count || 1, 1),
    }));
    
    // Sort
    const sorted = [...processed];
    if (sortKey) {
      sorted.sort((a, b) => {
        let aVal = a[sortKey];
        let bVal = b[sortKey];
        
        if (typeof aVal === 'string') {
          aVal = aVal.toLowerCase();
          bVal = (bVal || '').toLowerCase();
        }
        
        if (aVal < bVal) return sortDir === 'asc' ? -1 : 1;
        if (aVal > bVal) return sortDir === 'asc' ? 1 : -1;
        return 0;
      });
    }
    
    // Add rank
    return sorted.map((row, idx) => ({
      ...row,
      rank: idx + 1,
      pct: totalCount > 0 ? (row.total_count / totalCount) * 100 : 0,
    }));
  }, [data, sortKey, sortDir, totalCount]);

  // Column definitions
  const columns = useMemo(() => [
    { key: 'rank', label: '#', width: '32px', sortable: false },
    { key: 'opportunity', label: 'Opp', width: '50px', sortable: false, special: 'opportunity' },
    { key: 'fbl_procedures', label: 'CPT', width: 'auto', sortable: true },
    { key: 'fbl_diagnoses', label: 'ICD', width: 'auto', sortable: true },
    { key: 'total_count', label: 'Total', width: '50px', sortable: true, align: 'right' },
    { key: 'auto_breakdown', label: 'Automated', width: '90px', sortable: false, special: 'auto' },
    { key: 'manual_breakdown', label: 'Manual', width: '90px', sortable: false, special: 'manual' },
    { key: 'manual_full', label: '✓ Man', width: '50px', sortable: true, align: 'right', highlight: true },
  ], []);

  // Handle column header click
  const handleHeaderClick = useCallback((key) => {
    const col = columns.find(c => c.key === key);
    if (!col?.sortable) return;
    
    if (sortKey === key) {
      setSortDir(prev => prev === 'asc' ? 'desc' : 'asc');
    } else {
      setSortKey(key);
      setSortDir('desc');
    }
  }, [sortKey, columns]);

  // Handle row interactions
  const handleRowClick = useCallback((row) => {
    if (onRowClick) {
      onRowClick({
        procedure_list: row.fbl_procedures || row.procedure_list,
        diagnosis_list: row.fbl_diagnoses || row.diagnosis_list,
        count: row.total_count,
        hs: row.health_system_code || row.hs,
        sl: row.service_line || row.sl,
      });
    }
  }, [onRowClick]);

  const handleRowMouseEnter = useCallback((row) => {
    setHoveredRow(row.rank);
    if (onRowHover) {
      const cptCodes = (row.fbl_procedures || '').split(',').filter(Boolean).length;
      const icdCodes = (row.fbl_diagnoses || '').split(',').filter(Boolean).length;
      const opportunityPct = ((row.manual_full / row.total_count) * 100).toFixed(1);
      const automationPct = ((row.auto_total / row.total_count) * 100).toFixed(1);
      
      onRowHover({
        ...row,
        hoverMessage: `${row.fbl_procedures} + ${row.fbl_diagnoses} | ` +
          `Total: ${row.total_count} cases | ` +
          `Auto: ${row.auto_total} (${automationPct}%) | ` +
          `Manual Full: ${row.manual_full} (${opportunityPct}% opportunity)`,
      });
    }
  }, [onRowHover]);

  const handleRowMouseLeave = useCallback(() => {
    setHoveredRow(null);
    if (onRowLeave) onRowLeave();
  }, [onRowLeave]);

  // Format code lists for display
  const formatCodeList = (codeString, maxCodes = 3) => {
    if (!codeString) return '—';
    const codes = codeString.split(',').map(c => c.trim()).filter(Boolean);
    if (codes.length <= maxCodes) {
      return codes.join(', ');
    }
    return `${codes.slice(0, maxCodes).join(', ')} +${codes.length - maxCodes}`;
  };

  // Styles
  const containerStyle = {
    display: 'flex',
    flexDirection: 'column',
    height: '100%',
    overflow: 'hidden',
    fontFamily: 'inherit',
    fontSize: '12px',
  };

  const tableContainerStyle = {
    flex: 1,
    overflow: 'auto',
  };

  const tableStyle = {
    width: '100%',
    borderCollapse: 'collapse',
    tableLayout: 'fixed',
  };

  const thStyle = {
    position: 'sticky',
    top: 0,
    background: '#f8f9fa',
    padding: '6px 8px',
    textAlign: 'left',
    fontWeight: 600,
    fontSize: '10px',
    color: '#555',
    textTransform: 'uppercase',
    letterSpacing: '0.3px',
    borderBottom: '1px solid #e0e0e0',
    userSelect: 'none',
    whiteSpace: 'nowrap',
    zIndex: 1,
  };

  const thSortableStyle = {
    ...thStyle,
    cursor: 'pointer',
    transition: 'background 0.15s ease',
  };

  const tdStyle = {
    padding: '6px 8px',
    borderBottom: '1px solid rgba(0,0,0,0.04)',
    whiteSpace: 'nowrap',
    overflow: 'hidden',
    textOverflow: 'ellipsis',
  };

  const codeStyle = {
    fontFamily: 'ui-monospace, SFMono-Regular, "SF Mono", Consolas, monospace',
    fontSize: '10px',
    color: '#444',
  };

  // Summary stats
  const summaryStats = useMemo(() => {
    const totalManualFull = sortedData.reduce((sum, row) => sum + (row.manual_full || 0), 0);
    const totalAutoTotal = sortedData.reduce((sum, row) => sum + (row.auto_total || 0), 0);
    return { totalManualFull, totalAutoTotal };
  }, [sortedData]);

  if (!data.length) {
    return (
      <div style={{ ...containerStyle, alignItems: 'center', justifyContent: 'center', color: '#888' }}>
        <i className="bi bi-inbox me-2"></i>
        No codesets to display
      </div>
    );
  }

  return (
    <div style={containerStyle}>
      {/* Summary bar */}
      <div style={{
        display: 'flex',
        justifyContent: 'space-between',
        alignItems: 'center',
        padding: '6px 10px',
        background: 'linear-gradient(135deg, #f8f9fa 0%, #f5f0ff 100%)',
        borderBottom: '1px solid #e8e8e8',
        fontSize: '11px',
        color: '#666',
        gap: '12px',
      }}>
        <span>
          <strong>{sortedData.length}</strong> codesets
        </span>
        <span style={{ display: 'flex', gap: '12px' }}>
          <span title="Total manual full matches (automation opportunities)">
            <i className="bi bi-star-fill me-1" style={{ color: COLORS.full, fontSize: '10px' }} />
            <strong style={{ color: COLORS.manual }}>{fmt(summaryStats.totalManualFull)}</strong>
            <span style={{ color: '#999' }}> opps</span>
          </span>
          <span title="Total automated cases">
            <i className="bi bi-robot me-1" style={{ color: COLORS.auto, fontSize: '10px' }} />
            <strong style={{ color: COLORS.auto }}>{fmt(summaryStats.totalAutoTotal)}</strong>
            <span style={{ color: '#999' }}> auto</span>
          </span>
        </span>
      </div>

      {/* Legend */}
      <div style={{
        display: 'flex',
        gap: '12px',
        padding: '4px 10px',
        fontSize: '9px',
        color: '#888',
        borderBottom: '1px solid #f0f0f0',
      }}>
        <span><span style={{ display: 'inline-block', width: 8, height: 8, background: COLORS.full, borderRadius: 1, marginRight: 3 }}></span>Full</span>
        <span><span style={{ display: 'inline-block', width: 8, height: 8, background: COLORS.partial, borderRadius: 1, marginRight: 3 }}></span>Partial</span>
        <span><span style={{ display: 'inline-block', width: 8, height: 8, background: COLORS.miss, borderRadius: 1, marginRight: 3 }}></span>Miss</span>
      </div>

      {/* Table */}
      <div style={tableContainerStyle}>
        <table style={tableStyle}>
          <thead>
            <tr>
              {columns.map(col => (
                <th
                  key={col.key}
                  style={{
                    ...(col.sortable ? thSortableStyle : thStyle),
                    width: col.width,
                    textAlign: col.align || 'left',
                    background: col.highlight ? 'rgba(156, 39, 176, 0.08)' : '#f8f9fa',
                  }}
                  onClick={() => handleHeaderClick(col.key)}
                  onMouseEnter={(e) => col.sortable && (e.target.style.background = col.highlight ? 'rgba(156, 39, 176, 0.15)' : '#eee')}
                  onMouseLeave={(e) => col.sortable && (e.target.style.background = col.highlight ? 'rgba(156, 39, 176, 0.08)' : '#f8f9fa')}
                >
                  {col.label}
                  {col.sortable && sortKey === col.key && (
                    <i 
                      className={`bi bi-caret-${sortDir === 'asc' ? 'up' : 'down'}-fill ms-1`}
                      style={{ fontSize: '9px' }}
                    />
                  )}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {sortedData.map((row) => {
              const isSelected = selectedRow && 
                (selectedRow.procedure_list === row.fbl_procedures || selectedRow.procedure_list === row.procedure_list) && 
                (selectedRow.diagnosis_list === row.fbl_diagnoses || selectedRow.diagnosis_list === row.diagnosis_list);
              const isHovered = hoveredRow === row.rank;

              return (
                <tr
                  key={`${row.fbl_procedures}-${row.fbl_diagnoses}-${row.rank}`}
                  onClick={() => handleRowClick(row)}
                  onMouseEnter={() => handleRowMouseEnter(row)}
                  onMouseLeave={handleRowMouseLeave}
                  style={{
                    cursor: 'pointer',
                    background: isSelected 
                      ? 'rgba(126, 87, 194, 0.12)' 
                      : isHovered 
                        ? 'rgba(0, 0, 0, 0.03)' 
                        : 'transparent',
                    transition: 'background 0.15s ease',
                    borderLeft: isSelected ? '3px solid #7e57c2' : '3px solid transparent',
                  }}
                >
                  <td style={{ ...tdStyle, color: '#aaa', fontSize: '10px' }}>
                    {row.rank}
                  </td>
                  <td style={tdStyle}>
                    <OpportunityIndicator 
                      manualFull={row.manual_full} 
                      autoTotal={row.auto_total}
                      totalCount={row.total_count} 
                    />
                  </td>
                  <td style={{ ...tdStyle, ...codeStyle }} title={row.fbl_procedures}>
                    {formatCodeList(row.fbl_procedures)}
                  </td>
                  <td style={{ ...tdStyle, ...codeStyle }} title={row.fbl_diagnoses}>
                    {formatCodeList(row.fbl_diagnoses)}
                  </td>
                  <td style={{ ...tdStyle, textAlign: 'right', fontWeight: 500, fontSize: '11px' }}>
                    {fmt(row.total_count)}
                  </td>
                  <td style={tdStyle}>
                    <BreakdownBar 
                      full={row.auto_full}
                      partial={row.auto_partial}
                      miss={row.auto_miss}
                      total={row.auto_total}
                      isManual={false}
                    />
                  </td>
                  <td style={tdStyle}>
                    <BreakdownBar 
                      full={row.manual_full}
                      partial={row.manual_partial}
                      miss={row.manual_miss}
                      total={row.manual_total}
                      isManual={true}
                    />
                  </td>
                  <td style={{ 
                    ...tdStyle, 
                    textAlign: 'right', 
                    fontWeight: 600, 
                    fontSize: '11px',
                    color: row.manual_full > 0 ? COLORS.manual : '#ccc',
                    background: row.manual_full > 10 ? 'rgba(156, 39, 176, 0.06)' : 'transparent',
                  }}>
                    {row.manual_full > 0 ? fmt(row.manual_full) : '—'}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}
