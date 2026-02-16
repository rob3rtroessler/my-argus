/**
 * FblCodesetExplorerTile
 * 
 * Displays CPT+ICD codeset combinations with fingerprint distributions.
 * Uses pre-aggregated data from gold_fbl_codeset_detail table.
 * Clicking a fingerprint sends those cases to Codeset Detail.
 */
import React, { useState, useEffect, useMemo, useCallback } from 'react';
import { useCodesetSummary } from '../api/queries';
import { useFblFilters } from '../context/FblFilterContext';
import FblTileWrapper from './FblTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import { FBL_TILE_TYPES, FBL_TILE_CAPABILITIES } from '../constants/tileRegistry';

const TILE_ID = 'fbl-codeset-explorer';
const TILE_TYPE = FBL_TILE_TYPES.CODESET_EXPLORER;
const PAGE_SIZE = 30;

// Color scheme matching Ingestion & Summary
const COLORS = {
  autoPerfect: '#c4c8cc',    // Grey for auto perfect match
  autoRevision: '#ff9800',   // Orange for auto revisions
  manualPerfect: '#7e57c2',  // Purple for manual opportunities
  manualOther: '#c4c8cc',    // Grey for manual non-perfect
  hover: '#e3f2fd',
  text: '#333',
  textMuted: '#888',
};

// Match category keys (same as Ingestion & Summary)
const MATCH_CATEGORIES = [
  { key: 'cpt_match_picd_match_icds_match', label: 'Perfect Match', short: 'CPT✓ PICD✓ ICD✓' },
  { key: 'cpt_match_picd_miss_icds_match', label: 'CPT + ICDs correct, wrong primary', short: 'CPT✓ PICD✗ ICD✓' },
  { key: 'cpt_match_picd_match_icds_miss', label: 'CPT + Primary correct, ICDs incomplete', short: 'CPT✓ PICD✓ ICD✗' },
  { key: 'cpt_match_picd_miss_icds_miss', label: 'Only CPT correct', short: 'CPT✓ PICD✗ ICD✗' },
  { key: 'cpt_miss_picd_match_icds_match', label: 'All ICDs correct, CPT wrong', short: 'CPT✗ PICD✓ ICD✓' },
  { key: 'cpt_miss_picd_miss_icds_match', label: 'ICDs present but wrong order, CPT wrong', short: 'CPT✗ PICD✗ ICD✓' },
  { key: 'cpt_miss_picd_match_icds_miss', label: 'Only Primary ICD correct', short: 'CPT✗ PICD✓ ICD✗' },
  { key: 'cpt_miss_picd_miss_icds_miss', label: 'Total Miss', short: 'CPT✗ PICD✗ ICD✗' },
];

// Fingerprint Glyph component
function FingerprintGlyph({ distribution, maxValue, caseStatus, onClick, onHover, onLeave }) {
  const isAuto = caseStatus === 'Automated';
  const barWidth = 4;
  const barGap = 1;
  const maxHeight = 16;
  const totalWidth = MATCH_CATEGORIES.length * (barWidth + barGap) - barGap;
  
  return (
    <svg 
      width={totalWidth + 4} 
      height={maxHeight + 4} 
      style={{ cursor: 'pointer', display: 'block' }}
      onClick={onClick}
      onMouseEnter={onHover}
      onMouseLeave={onLeave}
    >
      <rect 
        x={0} y={0} 
        width={totalWidth + 4} 
        height={maxHeight + 4} 
        fill="transparent" 
        rx={2}
      />
      {MATCH_CATEGORIES.map((cat, i) => {
        const value = distribution[cat.key] || 0;
        const height = Math.max(2, maxValue > 0 ? (value / maxValue) * maxHeight : 2);
        const isPerfect = i === 0;
        
        // Auto: Perfect=grey, Others=orange
        // Manual: Perfect=purple, Others=grey
        const fill = isAuto
          ? (isPerfect ? COLORS.autoPerfect : COLORS.autoRevision)
          : (isPerfect ? COLORS.manualPerfect : COLORS.manualOther);
        
        return (
          <rect
            key={cat.key}
            x={2 + i * (barWidth + barGap)}
            y={2 + maxHeight - height}
            width={barWidth}
            height={height}
            fill={fill}
            rx={1}
          />
        );
      })}
    </svg>
  );
}

export default function FblCodesetExplorerTile({
  id = TILE_ID,
  onRemove,
  onRename,
  isEditMode,
}) {
  const [title, setTitle] = useState(FBL_TILE_CAPABILITIES[TILE_TYPE].label);
  const [hoverInfo, setHoverInfo] = useState(null);
  const [hoveredRow, setHoveredRow] = useState(null);
  const [page, setPage] = useState(0);
  const [sortConfig, setSortConfig] = useState({ key: 'opp_impact', direction: 'desc' });

  // Context
  const { 
    tileFilters,
    setFilter, 
    registerTile, 
    unregisterTile,
    getPublishersFor,
    getSubscribersFor,
  } = useFblFilters();

  // Get upstream filter (from Ingestion & Summary)
  const upstreamFilter = useMemo(() => {
    const publishers = getPublishersFor(id);
    if (publishers.length === 0) return null;
    
    for (const pubId of publishers) {
      const filter = tileFilters[pubId];
      if (filter?.type === 'ingestion_drill' || filter?.type === 'scorecard_drill') {
        return filter;
      }
    }
    return null;
  }, [id, tileFilters, getPublishersFor]);

  // Determine if we have the required filters to fetch
  const canFetch = useMemo(() => {
    if (!upstreamFilter) return false;
    const { hs, sl } = upstreamFilter;
    return Boolean(hs && sl);
  }, [upstreamFilter]);

  // Build query params from upstream filter
  const queryParams = useMemo(() => {
    if (!canFetch || !upstreamFilter) return {};
    return {
      hs: upstreamFilter.hs,
      sl: upstreamFilter.sl,
      match_category: upstreamFilter.match_category || '',
      batch_dates: upstreamFilter.batch_dates || [],
    };
  }, [canFetch, upstreamFilter]);

  // Fetch pre-aggregated labelset data
  const { data, isLoading, error } = useCodesetSummary(queryParams, {
    enabled: canFetch,
  });

  // Process data - transform column names into structured objects with computed fields
  const processedData = useMemo(() => {
    if (!data?.data) return [];
    
    return data.data.map(row => {
      const total = row.total_count || 0;
      const autoTotal = row.auto_total || 0;
      const manualTotal = row.manual_total || 0;
      const manualPerfect = row.manual_cpt_match_picd_match_icds_match || 0;
      const autoRevisions = autoTotal - (row.auto_cpt_match_picd_match_icds_match || 0);
      
      // Opportunity calculations
      const oppRatio = total > 0 ? manualPerfect / total : 0;
      const currentAutoRate = total > 0 ? autoTotal / total : 0;
      const newAutoRate = total > 0 ? (autoTotal + manualPerfect) / total : 0;
      const oppImpact = newAutoRate - currentAutoRate; // Delta
      
      return {
        fbl_procedures: row.fbl_procedures || '',
        fbl_diagnoses: row.fbl_diagnoses || '',
        health_system_code: row.health_system_code || upstreamFilter?.hs || '',
        service_line: row.service_line || upstreamFilter?.sl || '',
        automation_category: row.automation_category || '',
        total_count: total,
        auto_total: autoTotal,
        manual_total: manualTotal,
        auto_revisions: autoRevisions,
        manual_opportunities: manualPerfect,
        opp_ratio: oppRatio,
        opp_impact: oppImpact,
        current_auto_rate: currentAutoRate,
        new_auto_rate: newAutoRate,
        // 8-category distributions for Auto
        auto_distribution: {
          cpt_match_picd_match_icds_match: row.auto_cpt_match_picd_match_icds_match || 0,
          cpt_match_picd_miss_icds_match: row.auto_cpt_match_picd_miss_icds_match || 0,
          cpt_match_picd_match_icds_miss: row.auto_cpt_match_picd_match_icds_miss || 0,
          cpt_match_picd_miss_icds_miss: row.auto_cpt_match_picd_miss_icds_miss || 0,
          cpt_miss_picd_match_icds_match: row.auto_cpt_miss_picd_match_icds_match || 0,
          cpt_miss_picd_miss_icds_match: row.auto_cpt_miss_picd_miss_icds_match || 0,
          cpt_miss_picd_match_icds_miss: row.auto_cpt_miss_picd_match_icds_miss || 0,
          cpt_miss_picd_miss_icds_miss: row.auto_cpt_miss_picd_miss_icds_miss || 0,
        },
        // 8-category distributions for Manual
        manual_distribution: {
          cpt_match_picd_match_icds_match: row.manual_cpt_match_picd_match_icds_match || 0,
          cpt_match_picd_miss_icds_match: row.manual_cpt_match_picd_miss_icds_match || 0,
          cpt_match_picd_match_icds_miss: row.manual_cpt_match_picd_match_icds_miss || 0,
          cpt_match_picd_miss_icds_miss: row.manual_cpt_match_picd_miss_icds_miss || 0,
          cpt_miss_picd_match_icds_match: row.manual_cpt_miss_picd_match_icds_match || 0,
          cpt_miss_picd_miss_icds_match: row.manual_cpt_miss_picd_miss_icds_match || 0,
          cpt_miss_picd_match_icds_miss: row.manual_cpt_miss_picd_match_icds_miss || 0,
          cpt_miss_picd_miss_icds_miss: row.manual_cpt_miss_picd_miss_icds_miss || 0,
        },
      };
    });
  }, [data, upstreamFilter]);
  
  // Sort data
  const sortedData = useMemo(() => {
    if (!sortConfig.key) return processedData;
    
    return [...processedData].sort((a, b) => {
      let aVal = a[sortConfig.key];
      let bVal = b[sortConfig.key];
      
      // Handle string comparisons
      if (typeof aVal === 'string') {
        aVal = aVal.toLowerCase();
        bVal = bVal.toLowerCase();
      }
      
      if (aVal < bVal) return sortConfig.direction === 'asc' ? -1 : 1;
      if (aVal > bVal) return sortConfig.direction === 'asc' ? 1 : -1;
      return 0;
    });
  }, [processedData, sortConfig]);
  
  // Handle sort
  const handleSort = useCallback((key) => {
    setSortConfig(prev => ({
      key,
      direction: prev.key === key && prev.direction === 'desc' ? 'asc' : 'desc',
    }));
    setPage(0); // Reset to first page on sort
  }, []);

  // Max values for fingerprint scaling (use reduce to avoid stack overflow with large arrays)
  const maxAutoValue = useMemo(() => {
    let max = 1;
    for (const row of processedData) {
      for (const cat of MATCH_CATEGORIES) {
        const val = row.auto_distribution[cat.key] || 0;
        if (val > max) max = val;
      }
    }
    return max;
  }, [processedData]);

  const maxManualValue = useMemo(() => {
    let max = 1;
    for (const row of processedData) {
      for (const cat of MATCH_CATEGORIES) {
        const val = row.manual_distribution[cat.key] || 0;
        if (val > max) max = val;
      }
    }
    return max;
  }, [processedData]);

  // Pagination (uses sorted data)
  const totalPages = Math.ceil(sortedData.length / PAGE_SIZE);
  const paginatedData = useMemo(() => {
    const start = page * PAGE_SIZE;
    return sortedData.slice(start, start + PAGE_SIZE);
  }, [sortedData, page]);

  // Reset page when data changes
  useEffect(() => {
    setPage(0);
  }, [processedData.length, upstreamFilter]);

  // Totals for DataFlowBadge
  const totalCases = useMemo(() => {
    return processedData.reduce((sum, row) => sum + (row.total_count || 0), 0);
  }, [processedData]);
  const totalLabelsets = processedData.length;

  // Register tile
  useEffect(() => {
    registerTile(id, TILE_TYPE, { label: title });
    return () => unregisterTile(id);
  }, [id, registerTile, unregisterTile, title]);

  // Connection names
  const publishers = getPublishersFor(id);
  const subscribers = getSubscribersFor(id);
  const upstreamName = publishers.length > 0 ? 'Ingestion & Summary' : null;
  const downstreamName = subscribers.length > 0 ? 'Codeset Detail' : null;

  // Handle fingerprint click - publish to Codeset Detail
  const handleFingerprintClick = useCallback((row, caseStatus) => {
    const caseCount = caseStatus === 'Automated' ? row.auto_total : row.manual_total;
    
    setFilter(id, {
      type: 'codeset_drill',
      hs: row.health_system_code,
      sl: row.service_line,
      fbl_procedures: row.fbl_procedures,
      fbl_diagnoses: row.fbl_diagnoses,
      automation_category: row.automation_category,
      case_status: caseStatus,
      batch_dates: upstreamFilter?.batch_dates || [],
      caseCount,
    });
  }, [id, setFilter, upstreamFilter]);

  // Handle fingerprint hover
  const handleFingerprintHover = useCallback((row, caseStatus, distribution) => {
    const total = caseStatus === 'Automated' ? row.auto_total : row.manual_total;
    const perfectKey = 'cpt_match_picd_match_icds_match';
    const perfectCount = distribution[perfectKey] || 0;
    const perfectPct = total > 0 ? Math.round((perfectCount / total) * 100) : 0;
    
    setHoverInfo({
      cpt: row.fbl_procedures,
      icd: row.fbl_diagnoses,
      caseStatus,
      total,
      perfectCount,
      perfectPct,
      isClickable: total > 0,
    });
  }, []);

  // Format number
  const fmt = (n) => n?.toLocaleString() || '—';

  // Render content
  const renderContent = () => {
    if (isLoading) {
      return (
        <div className="d-flex align-items-center justify-content-center h-100">
          <div className="spinner-border spinner-border-sm text-secondary me-2" />
          <span className="text-muted">Loading codesets...</span>
        </div>
      );
    }

    if (error) {
      return (
        <div className="d-flex align-items-center justify-content-center h-100">
          <span className="text-danger">Error: {error.message}</span>
        </div>
      );
    }

    if (!canFetch) {
      return (
        <div className="d-flex align-items-center justify-content-center h-100">
          <span className="text-muted">Select a filter from Ingestion & Summary</span>
        </div>
      );
    }

    if (processedData.length === 0) {
      return (
        <div className="d-flex align-items-center justify-content-center h-100">
          <span className="text-muted">No codesets found</span>
        </div>
      );
    }

    // Sortable header component
    const SortableHeader = ({ label, sortKey, width, align = 'left', color = '#495057' }) => (
      <th 
        onClick={() => handleSort(sortKey)}
        style={{ 
          width, 
          padding: '8px', 
          fontSize: '10px', 
          fontWeight: 600, 
          color,
          textAlign: align,
          cursor: 'pointer',
          userSelect: 'none',
        }}
      >
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: align === 'center' ? 'center' : align === 'right' ? 'flex-end' : 'flex-start', gap: '4px' }}>
          {label}
          <span style={{ fontSize: '8px', opacity: sortConfig.key === sortKey ? 1 : 0.3 }}>
            {sortConfig.key === sortKey ? (sortConfig.direction === 'asc' ? '▲' : '▼') : '▼'}
          </span>
        </div>
      </th>
    );

    // Build context info from upstream filter
    const contextInfo = upstreamFilter ? {
      hs: upstreamFilter.hs,
      sl: upstreamFilter.sl,
      batchCount: upstreamFilter.batch_dates?.length || 0,
      caseStatus: upstreamFilter.case_status,
      matchCategory: upstreamFilter.match_category,
    } : null;

    return (
      <div className="codeset-explorer-container" style={{ height: '100%', display: 'flex', flexDirection: 'column' }}>
        {/* Tile Context: Upstream filter summary */}
        {contextInfo && (
          <div className="tile-context" style={{
            padding: '6px 12px',
            background: 'linear-gradient(135deg, #f5f8fa 0%, #f8fafb 100%)',
            borderBottom: '1px solid #e0e8ed',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
            flexShrink: 0,
          }}>
            <div style={{ display: 'flex', alignItems: 'center', gap: '8px' }}>
              {/* Health System pill */}
              <span style={{
                fontSize: '10px',
                fontWeight: 600,
                color: '#336b7f',
                background: '#e8f4f8',
                padding: '2px 8px',
                borderRadius: '10px',
              }}>
                {contextInfo.hs}
              </span>
              {/* Service Line pill */}
              <span style={{
                fontSize: '10px',
                fontWeight: 500,
                color: '#5a6a70',
                background: '#f0f4f6',
                padding: '2px 8px',
                borderRadius: '10px',
              }}>
                {contextInfo.sl}
              </span>
              {/* Batch count */}
              <span style={{ fontSize: '10px', color: '#888' }}>
                {contextInfo.batchCount} batch{contextInfo.batchCount !== 1 ? 'es' : ''}
              </span>
            </div>
            
            {/* Filter indicators */}
            <div style={{ display: 'flex', alignItems: 'center', gap: '8px', fontSize: '10px' }}>
              {/* Case status */}
              <span style={{
                color: contextInfo.caseStatus === 'Automated' ? '#336b7f' : '#8B6F61',
                fontWeight: 500,
              }}>
                {contextInfo.caseStatus || 'All'}
              </span>
              {/* Match category if filtered */}
              {contextInfo.matchCategory && (
                <>
                  <span style={{ color: '#ccc' }}>·</span>
                  <span style={{ color: '#7e57c2', fontWeight: 500 }}>
                    Filtered
                  </span>
                </>
              )}
              {/* Labelset count */}
              <span style={{
                background: '#fff',
                padding: '2px 8px',
                borderRadius: '10px',
                border: '1px solid #e0e8ed',
                color: '#666',
              }}>
                {fmt(sortedData.length)} labelsets
              </span>
            </div>
          </div>
        )}
        
        {/* Table */}
        <div className="table-body" style={{ flex: 1, overflow: 'auto' }}>
          <table className="table table-sm mb-0" style={{ fontSize: '11px', tableLayout: 'fixed' }}>
            <thead className="table-header" style={{ position: 'sticky', top: 0, background: '#f8f9fa', zIndex: 1, borderBottom: '2px solid #dee2e6' }}>
              <tr>
                <SortableHeader label="Cat" sortKey="automation_category" width="5%" align="center" />
                <SortableHeader label="Customer CPTs" sortKey="fbl_procedures" width="14%" />
                <SortableHeader label="Customer ICDs" sortKey="fbl_diagnoses" width="16%" />
                <SortableHeader label="Cases" sortKey="total_count" width="13%" align="center" />
                <SortableHeader label="Auto Detail" sortKey="auto_revisions" width="18%" align="center" color="#336b7f" />
                <SortableHeader label="Manual Detail" sortKey="manual_opportunities" width="18%" align="center" color="#8B6F61" />
                <SortableHeader label="Opportunity" sortKey="opp_impact" width="16%" align="center" color="#7e57c2" />
              </tr>
            </thead>
            <tbody>
              {paginatedData.map((row, idx) => {
                const globalIdx = page * PAGE_SIZE + idx;
                const isEven = idx % 2 === 0;
                
                return (
                <tr 
                  key={`${row.fbl_procedures}__${row.fbl_diagnoses}__${globalIdx}`}
                  style={{ 
                    background: hoveredRow === globalIdx 
                      ? COLORS.hover 
                      : isEven ? '#ffffff' : '#fafbfc',
                  }}
                  onMouseEnter={() => setHoveredRow(globalIdx)}
                  onMouseLeave={() => setHoveredRow(null)}
                >
                  {/* Automation Category */}
                  <td style={{ padding: '6px 4px', fontSize: '9px', fontWeight: 500, color: '#666', verticalAlign: 'middle', textAlign: 'center' }}>
                    {row.automation_category || '—'}
                  </td>
                  
                  {/* Customer CPTs */}
                  <td style={{ padding: '6px 8px', fontFamily: 'monospace', fontSize: '10px', verticalAlign: 'middle', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                    {row.fbl_procedures || '—'}
                  </td>
                  
                  {/* Customer ICDs */}
                  <td style={{ padding: '6px 8px', fontFamily: 'monospace', fontSize: '10px', verticalAlign: 'middle', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }} title={row.fbl_diagnoses}>
                    {row.fbl_diagnoses || '—'}
                  </td>
                  
                  {/* Cases: Total | Auto | Manual */}
                  <td style={{ padding: '6px 8px', verticalAlign: 'middle', textAlign: 'center' }}>
                    <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', gap: '4px', fontSize: '10px' }}>
                      <span style={{ fontWeight: 600 }}>{fmt(row.total_count)}</span>
                      <span style={{ color: '#999' }}>|</span>
                      <span style={{ color: '#336b7f' }}>{fmt(row.auto_total)}</span>
                      <span style={{ color: '#999' }}>|</span>
                      <span style={{ color: '#8B6F61' }}>{fmt(row.manual_total)}</span>
                    </div>
                  </td>
                  
                  {/* Auto Detail: Revisions + Fingerprint + Investigate */}
                  <td style={{ padding: '6px 8px', verticalAlign: 'middle' }}>
                    {row.auto_total > 0 ? (
                      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', gap: '4px' }}>
                        <span style={{ 
                          fontSize: '10px', 
                          color: row.auto_revisions > 0 ? '#ff9800' : '#999',
                          fontWeight: row.auto_revisions > 0 ? 600 : 400,
                          minWidth: '24px', 
                          textAlign: 'right' 
                        }}>
                          {row.auto_revisions > 0 ? fmt(row.auto_revisions) : '—'}
                        </span>
                        <FingerprintGlyph
                          distribution={row.auto_distribution}
                          maxValue={maxAutoValue}
                          caseStatus="Automated"
                          onClick={() => handleFingerprintClick(row, 'Automated')}
                          onHover={() => handleFingerprintHover(row, 'Automated', row.auto_distribution)}
                          onLeave={() => setHoverInfo(null)}
                        />
                        <button
                          onClick={() => handleFingerprintClick(row, 'Automated')}
                          style={{
                            border: '1px solid #336b7f',
                            background: 'transparent',
                            color: '#336b7f',
                            cursor: 'pointer',
                            padding: '1px 6px',
                            fontSize: '8px',
                            borderRadius: '10px',
                            fontWeight: 500,
                          }}
                          title="Investigate automated cases"
                        >
                          Investigate
                        </button>
                      </div>
                    ) : (
                      <span style={{ color: '#ccc', fontSize: '10px', textAlign: 'center', display: 'block' }}>—</span>
                    )}
                  </td>
                  
                  {/* Manual Detail: Opportunities + Fingerprint + Investigate */}
                  <td style={{ padding: '6px 8px', verticalAlign: 'middle' }}>
                    {row.manual_total > 0 ? (
                      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'center', gap: '4px' }}>
                        <span style={{ 
                          fontSize: '10px', 
                          color: row.manual_opportunities > 0 ? '#7e57c2' : '#999',
                          fontWeight: row.manual_opportunities > 0 ? 600 : 400,
                          minWidth: '24px', 
                          textAlign: 'right' 
                        }}>
                          {row.manual_opportunities > 0 ? fmt(row.manual_opportunities) : '—'}
                        </span>
                        <FingerprintGlyph
                          distribution={row.manual_distribution}
                          maxValue={maxManualValue}
                          caseStatus="Manual"
                          onClick={() => handleFingerprintClick(row, 'Manual')}
                          onHover={() => handleFingerprintHover(row, 'Manual', row.manual_distribution)}
                          onLeave={() => setHoverInfo(null)}
                        />
                        <button
                          onClick={() => handleFingerprintClick(row, 'Manual')}
                          style={{
                            border: '1px solid #8B6F61',
                            background: 'transparent',
                            color: '#8B6F61',
                            cursor: 'pointer',
                            padding: '1px 6px',
                            fontSize: '8px',
                            borderRadius: '10px',
                            fontWeight: 500,
                          }}
                          title="Investigate manual cases"
                        >
                          Investigate
                        </button>
                      </div>
                    ) : (
                      <span style={{ color: '#ccc', fontSize: '10px', textAlign: 'center', display: 'block' }}>—</span>
                    )}
                  </td>
                  
                  {/* Opportunity: Ratio + Impact */}
                  <td style={{ padding: '6px 8px', verticalAlign: 'middle', textAlign: 'center' }}>
                    {row.manual_opportunities > 0 ? (
                      <div style={{ display: 'flex', flexDirection: 'column', alignItems: 'center', gap: '1px' }}>
                        <span style={{ fontSize: '10px', color: '#7e57c2', fontWeight: 600 }}>
                          +{(row.opp_impact * 100).toFixed(1)}%
                        </span>
                        <span style={{ fontSize: '8px', color: '#999' }}>
                          ({(row.opp_ratio * 100).toFixed(0)}% of cases)
                        </span>
                      </div>
                    ) : (
                      <span style={{ color: '#ccc', fontSize: '10px' }}>—</span>
                    )}
                  </td>
                </tr>
              );
              })}
            </tbody>
          </table>
        </div>

        {/* Info Bar */}
        <div 
          className="info-bar"
          style={{
            padding: '6px 12px',
            background: 'linear-gradient(135deg, rgba(126, 87, 194, 0.03) 0%, rgba(51, 107, 127, 0.03) 100%)',
            borderTop: '1px solid rgba(0,0,0,0.06)',
            fontSize: '11px',
            color: '#666',
            minHeight: '32px',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'space-between',
          }}
        >
          <span style={{ flex: 1 }}>
            {hoverInfo ? (
              <>
                <strong>{hoverInfo.cpt}</strong> × <strong>{hoverInfo.icd?.substring(0, 20)}</strong>
                {' │ '}
                <span style={{ color: hoverInfo.caseStatus === 'Automated' ? '#336b7f' : '#8B6F61' }}>
                  {hoverInfo.caseStatus}
                </span>
                {': '}
                {fmt(hoverInfo.total)} cases
                {' │ '}
                Perfect: {hoverInfo.perfectCount} ({hoverInfo.perfectPct}%)
                {hoverInfo.isClickable && (
                  <span style={{ color: '#7e57c2', marginLeft: '8px' }}>← Click to explore</span>
                )}
              </>
            ) : (
              totalLabelsets > 0 
                ? `${fmt(totalLabelsets)} labelsets • ${fmt(totalCases)} cases`
                : 'Waiting for selection...'
            )}
          </span>
          
          {/* Pagination Controls */}
          {totalPages > 1 && (
            <div style={{ display: 'flex', alignItems: 'center', gap: '8px', marginLeft: '12px' }}>
              <button
                onClick={() => setPage(p => Math.max(0, p - 1))}
                disabled={page === 0}
                style={{
                  border: 'none',
                  background: page === 0 ? '#e9ecef' : '#f0f0f0',
                  color: page === 0 ? '#aaa' : '#555',
                  padding: '2px 8px',
                  borderRadius: '3px',
                  cursor: page === 0 ? 'not-allowed' : 'pointer',
                  fontSize: '10px',
                }}
              >
                ◀
              </button>
              <span style={{ fontSize: '10px', color: '#666', minWidth: '60px', textAlign: 'center' }}>
                {page + 1} / {totalPages}
              </span>
              <button
                onClick={() => setPage(p => Math.min(totalPages - 1, p + 1))}
                disabled={page >= totalPages - 1}
                style={{
                  border: 'none',
                  background: page >= totalPages - 1 ? '#e9ecef' : '#f0f0f0',
                  color: page >= totalPages - 1 ? '#aaa' : '#555',
                  padding: '2px 8px',
                  borderRadius: '3px',
                  cursor: page >= totalPages - 1 ? 'not-allowed' : 'pointer',
                  fontSize: '10px',
                }}
              >
                ▶
              </button>
            </div>
          )}
        </div>
      </div>
    );
  };

  return (
    <FblTileWrapper
      id={id}
      title={title}
      onTitleChange={setTitle}
      onRemove={onRemove}
      onRename={onRename}
      isEditMode={isEditMode}
      headerControls={
        <DataFlowBadge
          inputCount={totalCases}
          outputCount={totalLabelsets}
          hasUpstream={!!upstreamName}
          hasDownstream={!!downstreamName}
          upstreamLabel={upstreamName}
          downstreamLabel={downstreamName}
          className="me-2"
        />
      }
    >
      {renderContent()}
    </FblTileWrapper>
  );
}
