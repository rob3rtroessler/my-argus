// E/M Provider List Tile
// Table view of selected providers/coders with detailed metrics

import React, { useState, useMemo, forwardRef, useCallback } from 'react';

import EMTileWrapper from './EMTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import MiniSeverityBarVertical from './charts/MiniSeverityBarVertical';
import MiniDonutChart from './charts/MiniDonutChart';
import { useEMContext } from '../context/EMContext';
import { formatProviderName, formatCoderName, getSeverityColor } from '../utils/emDataProcessor';
import { EM_TILE_TYPES } from '../constants/tileRegistry';

const EMProviderListTile = forwardRef(({ 
  id, 
  title = "Provider Breakdown", 
  style, 
  className, 
  isEditMode, 
  onRemove, 
  onTitleChange, 
  children, 
  ...gridProps 
}, ref) => {
  // Context
  const { selectedEntities, groupBy, selectionMode, clearSelection, allAggregatedData, setDetailModalProvider } = useEMContext();
  
  // Use selected entities if any, otherwise show all aggregated data
  const displayData = useMemo(() => {
    if (selectedEntities && selectedEntities.length > 0) {
      return selectedEntities;
    }
    return allAggregatedData || [];
  }, [selectedEntities, allAggregatedData]);
  
  const hasSelection = selectedEntities && selectedEntities.length > 0;

  // Calculate selection stats for dataflow badge
  const selectionStats = useMemo(() => {
    if (!displayData || displayData.length === 0) {
      return { count: 0, cases: 0 };
    }
    const totalCases = displayData.reduce((sum, d) => sum + (d.txn_count || 0), 0);
    return { count: displayData.length, cases: totalCases };
  }, [displayData]);

  // Local state - default sort by severity delta ascending (most undercoding first)
  const [sortColumn, setSortColumn] = useState('undercoded_dollars');
  const [sortDirection, setSortDirection] = useState('desc');
  const [page, setPage] = useState(1);
  const pageSize = 25;

  // Sorted data
  const sortedData = useMemo(() => {
    if (!displayData || displayData.length === 0) return [];

    return [...displayData].sort((a, b) => {
      let aVal = a[sortColumn];
      let bVal = b[sortColumn];

      // Handle null/undefined for severity_delta sorting
      if (aVal == null && bVal == null) return 0;
      if (aVal == null) return sortDirection === 'asc' ? 1 : -1;
      if (bVal == null) return sortDirection === 'asc' ? -1 : 1;

      // Handle string comparison
      if (typeof aVal === 'string' && typeof bVal === 'string') {
        aVal = aVal.toLowerCase();
        bVal = bVal.toLowerCase();
      }

      if (sortDirection === 'asc') {
        return aVal < bVal ? -1 : aVal > bVal ? 1 : 0;
      } else {
        return aVal > bVal ? -1 : aVal < bVal ? 1 : 0;
      }
    });
  }, [displayData, sortColumn, sortDirection]);

  // Paginated data
  const paginatedData = useMemo(() => {
    const start = (page - 1) * pageSize;
    return sortedData.slice(start, start + pageSize);
  }, [sortedData, page]);

  const totalPages = Math.ceil(sortedData.length / pageSize);

  // Summary stats for footer
  const summaryStats = useMemo(() => {
    if (!sortedData || sortedData.length === 0) {
      return { totalCases: 0, avgSeverity: 0 };
    }
    const totalCases = sortedData.reduce((sum, d) => sum + d.txn_count, 0);
    const totalLow = sortedData.reduce((sum, d) => sum + d.txn_low, 0);
    const totalMed = sortedData.reduce((sum, d) => sum + d.txn_med, 0);
    const totalHigh = sortedData.reduce((sum, d) => sum + d.txn_high, 0);
    const avgSeverity = totalCases > 0 
      ? (totalLow * 1 + totalMed * 2 + totalHigh * 3) / totalCases 
      : 0;
    return { totalCases, avgSeverity };
  }, [sortedData]);

  // Handle sort
  const handleSort = useCallback((column) => {
    if (sortColumn === column) {
      setSortDirection(prev => prev === 'asc' ? 'desc' : 'asc');
    } else {
      setSortColumn(column);
      setSortDirection('desc');
    }
    setPage(1);
  }, [sortColumn]);

  // Sort icon
  const getSortIcon = (column) => {
    if (sortColumn !== column) {
      return <i className="bi bi-arrow-down-up text-muted ms-1" style={{ fontSize: '10px' }}></i>;
    }
    return sortDirection === 'asc' 
      ? <i className="bi bi-arrow-up text-primary ms-1" style={{ fontSize: '10px' }}></i>
      : <i className="bi bi-arrow-down text-primary ms-1" style={{ fontSize: '10px' }}></i>;
  };

  // Export to CSV
  const handleExport = useCallback(() => {
    if (sortedData.length === 0) return;

    const headers = [
      groupBy === 'provider' ? 'Provider Name' : 'Coder',
      'Total Cases',
      'Low',
      'Medium',
      'High',
      'Low %',
      'Med %',
      'High %',
      'Avg Level',
      'Undercoded Cases',
      'Undercoded %',
      'Undercoded $',
      'Overcoded Cases',
      'Overcoded %',
      'Overcoded $',
      'Total RVU',
    ];

    const csvData = sortedData.map(row => [
      row.name,
      row.txn_count,
      row.txn_low,
      row.txn_med,
      row.txn_high,
      (row.pct_low * 100).toFixed(1),
      (row.pct_med * 100).toFixed(1),
      (row.pct_high * 100).toFixed(1),
      row.avg_severity.toFixed(2),
      row.undercoded_cases || 0,
      row.undercoded_pct?.toFixed(1) || 0,
      row.undercoded_dollars?.toFixed(0) || 0,
      row.overcoded_cases || 0,
      row.overcoded_pct?.toFixed(1) || 0,
      row.overcoded_dollars?.toFixed(0) || 0,
      row.total_rvu != null ? row.total_rvu.toFixed(1) : '',
    ]);

    const csvContent = [headers, ...csvData]
      .map(row => row.map(cell => `"${cell}"`).join(','))
      .join('\n');

    const blob = new Blob([csvContent], { type: 'text/csv' });
    const url = window.URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `em_${groupBy}_breakdown_${new Date().toISOString().split('T')[0]}.csv`;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    window.URL.revokeObjectURL(url);
  }, [sortedData, groupBy]);

  // Dynamic title based on groupBy
  const displayTitle = groupBy === 'provider' ? 'Provider Breakdown' : 'Coder Breakdown';

  return (
    <EMTileWrapper
      ref={ref}
      style={style}
      className={className}
      title={displayTitle}
      id={id}
      tileType={EM_TILE_TYPES.PROVIDER_LIST}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      dataFlowBadge={
        <DataFlowBadge
          inputCount={selectionStats.cases > 0 ? selectionStats.cases : null}
          upstreamName="E/M Explorer"
          tileName={displayTitle}
          inputLabel="cases"
          inputDetail={`${selectionStats.count.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}`}
          onClearIn={hasSelection ? clearSelection : null}
        />
      }
      actions={
        <button
          className="btn-icon-border"
          onClick={handleExport}
          title="Export to CSV"
          disabled={sortedData.length === 0}
        >
          <i className="bi bi-download"></i>
        </button>
      }
      {...gridProps}
    >
      <div className="d-flex flex-column h-100">
        {/* Empty state - only show if no data at all */}
        {(!displayData || displayData.length === 0) && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="text-center text-muted">
              <i className="bi bi-table d-block mb-2" style={{ fontSize: '2rem', opacity: 0.4 }}></i>
              <div>No {groupBy === 'provider' ? 'providers' : 'coders'} available</div>
              <div className="small">Data loading or filters too restrictive</div>
            </div>
          </div>
        )}

        {/* Table */}
        {displayData && displayData.length > 0 && (
          <>
            {/* Horizontal scroll container */}
            <div className="flex-grow-1 overflow-auto">
              <div style={{ minWidth: '910px' }}>
                {/* Sticky Header */}
                <div 
                  className="d-flex align-items-center flex-shrink-0"
                  style={{ 
                    minHeight: '32px', 
                    padding: '4px 8px', 
                    background: 'rgba(151, 61, 218, 0.04)',
                    borderBottom: '1px solid var(--line, #e9ecef)',
                    position: 'sticky',
                    top: 0,
                    zIndex: 1,
                  }}
                >
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center"
                    style={{ width: '140px', minWidth: '140px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('name')}
                  >
                    {groupBy === 'provider' ? 'Provider' : 'Coder'}
                    {getSortIcon('name')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                    style={{ width: '70px', minWidth: '70px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('txn_count')}
                  >
                    Total
                    {getSortIcon('txn_count')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-center"
                    style={{ width: '70px', minWidth: '70px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('avg_severity')}
                  >
                    Avg
                    {getSortIcon('avg_severity')}
                  </div>
              <div 
                className="text-uppercase user-select-none d-flex align-items-center justify-content-center"
                style={{ width: '70px', minWidth: '70px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#059669' }}
                    onClick={() => handleSort('undercoded_dollars')}
                    title="RVU dollars lost to undercoding (opportunity)"
                  >
                    Under
                    {getSortIcon('undercoded_dollars')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-center"
                    style={{ width: '70px', minWidth: '70px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#dc2626' }}
                    onClick={() => handleSort('overcoded_dollars')}
                    title="RVU dollars from overcoding (compliance risk)"
                  >
                    Over
                    {getSortIcon('overcoded_dollars')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                    style={{ width: '55px', minWidth: '55px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('txn_low')}
                  >
                    Low
                    {getSortIcon('txn_low')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                    style={{ width: '55px', minWidth: '55px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('txn_med')}
                  >
                    Med
                    {getSortIcon('txn_med')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                    style={{ width: '55px', minWidth: '55px', cursor: 'pointer', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                    onClick={() => handleSort('txn_high')}
                  >
                    High
                    {getSortIcon('txn_high')}
                  </div>
                  <div 
                    className="text-uppercase user-select-none"
                    style={{ width: '220px', minWidth: '220px', fontSize: '10px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d', paddingLeft: '8px' }}
                  >
                    Specialty
                  </div>
                </div>

                {/* Table Body - using flexbox for alignment with header */}
                <div style={{ fontSize: '12px' }}>
                  {paginatedData.map((row, idx) => {
                    const nameDisplay = groupBy === 'provider' 
                      ? formatProviderName(row.name)
                      : { lastName: formatCoderName(row.name), firstName: '' };
                    const severityColor = getSeverityColor(row.avg_severity);
                    const pctLow = ((row.pct_low || 0) * 100).toFixed(1);
                    const pctMed = ((row.pct_med || 0) * 100).toFixed(1);
                    const pctHigh = ((row.pct_high || 0) * 100).toFixed(1);

                    return (
                      <div 
                        key={row.name || idx} 
                        className="d-flex align-items-center"
                        style={{ 
                          minHeight: '48px', 
                          padding: '4px 8px',
                          cursor: 'pointer',
                          borderBottom: '1px solid #f0f0f0',
                          transition: 'background-color 0.15s ease',
                        }}
                        onClick={() => setDetailModalProvider(row)}
                        onMouseEnter={(e) => e.currentTarget.style.backgroundColor = 'rgba(0,0,0,0.02)'}
                        onMouseLeave={(e) => e.currentTarget.style.backgroundColor = 'transparent'}
                      >
                        <div style={{ width: '140px', minWidth: '140px' }}>
                          <div className="fw-medium" style={{ fontSize: '11px' }}>{nameDisplay.lastName}</div>
                          {nameDisplay.firstName && (
                            <div className="small text-muted" style={{ fontSize: '10px' }}>{nameDisplay.firstName}</div>
                          )}
                        </div>
                        <div style={{ width: '70px', minWidth: '70px', textAlign: 'right' }}>
                          <span className="fw-semibold">{row.txn_count.toLocaleString()}</span>
                        </div>
                        <div style={{ width: '70px', minWidth: '70px' }}>
                          <div className="d-flex align-items-center justify-content-center gap-2">
                            <span className="fw-semibold" style={{ color: severityColor }}>
                              {row.avg_severity.toFixed(2)}
                            </span>
                            <MiniSeverityBarVertical
                              low={row.txn_low}
                              med={row.txn_med}
                              high={row.txn_high}
                              width={16}
                              height={36}
                            />
                          </div>
                        </div>
                        <div style={{ width: '70px', minWidth: '70px', textAlign: 'center' }}>
                          {row.undercoded_dollars > 0 ? (
                            <div 
                              style={{ fontSize: '10px' }}
                              title={`${row.undercoded_pct?.toFixed(1) || 0}% of cases (${row.undercoded_cases?.toLocaleString() || 0}) below benchmark`}
                            >
                              <div className="fw-semibold" style={{ color: '#059669' }}>
                                ${row.undercoded_dollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                              </div>
                              <div className="text-muted" style={{ fontSize: '9px' }}>
                                {row.undercoded_pct?.toFixed(0) || 0}% cases
                              </div>
                            </div>
                          ) : (
                            <span className="text-muted" style={{ fontSize: '10px' }}>—</span>
                          )}
                        </div>
                        <div style={{ width: '70px', minWidth: '70px', textAlign: 'center' }}>
                          {row.overcoded_dollars > 0 ? (
                            <div 
                              style={{ fontSize: '10px' }}
                              title={`${row.overcoded_pct?.toFixed(1) || 0}% of cases (${row.overcoded_cases?.toLocaleString() || 0}) above benchmark`}
                            >
                              <div className="fw-semibold" style={{ color: '#dc2626' }}>
                                ${row.overcoded_dollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                              </div>
                              <div className="text-muted" style={{ fontSize: '9px' }}>
                                {row.overcoded_pct?.toFixed(0) || 0}% cases
                              </div>
                            </div>
                          ) : (
                            <span className="text-muted" style={{ fontSize: '10px' }}>—</span>
                          )}
                        </div>
                        <div style={{ width: '55px', minWidth: '55px', textAlign: 'right' }}>
                          <div className="fw-medium" style={{ color: '#8fb996' }}>{row.txn_low.toLocaleString()}</div>
                          <div className="text-muted" style={{ fontSize: '10px' }}>({pctLow}%)</div>
                        </div>
                        <div style={{ width: '55px', minWidth: '55px', textAlign: 'right' }}>
                          <div className="fw-medium" style={{ color: '#c9a227' }}>{row.txn_med.toLocaleString()}</div>
                          <div className="text-muted" style={{ fontSize: '10px' }}>({pctMed}%)</div>
                        </div>
                        <div style={{ width: '55px', minWidth: '55px', textAlign: 'right' }}>
                          <div className="fw-medium" style={{ color: '#ff8787' }}>{row.txn_high.toLocaleString()}</div>
                          <div className="text-muted" style={{ fontSize: '10px' }}>({pctHigh}%)</div>
                        </div>
                        <div style={{ width: '220px', minWidth: '220px', display: 'flex', justifyContent: 'flex-start', paddingLeft: '8px' }}>
                          <MiniDonutChart
                            data={row.specialty_breakdown || []}
                            size={36}
                            innerRadius={8}
                            useGreyscale={true}
                            showLabel={true}
                          />
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            </div>

            {/* Footer - Instructions and pagination */}
            <div 
              className="d-flex align-items-center justify-content-center px-3 flex-shrink-0 border-top"
              style={{ 
                minHeight: '28px', 
                backgroundColor: 'rgba(151, 61, 218, 0.04)',
                fontSize: '11px',
                color: '#6c757d',
              }}
            >
              {totalPages > 1 ? (
                <div className="d-flex align-items-center gap-2">
                  <button
                    className="btn btn-sm btn-link p-0"
                    disabled={page === 1}
                    onClick={() => setPage(p => Math.max(1, p - 1))}
                  >
                    <i className="bi bi-chevron-left"></i>
                  </button>
                  <span className="text-muted">{page} / {totalPages}</span>
                  <button
                    className="btn btn-sm btn-link p-0"
                    disabled={page === totalPages}
                    onClick={() => setPage(p => Math.min(totalPages, p + 1))}
                  >
                    <i className="bi bi-chevron-right"></i>
                  </button>
                </div>
              ) : (
                <span className="fst-italic">
                  Click a row to view subcategory breakdown, or click headers to sort
                </span>
              )}
            </div>
          </>
        )}
      </div>
      {children}
    </EMTileWrapper>
  );
});

EMProviderListTile.displayName = 'EMProviderListTile';

export default EMProviderListTile;

