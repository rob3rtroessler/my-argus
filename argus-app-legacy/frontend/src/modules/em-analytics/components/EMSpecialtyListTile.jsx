// E/M Specialty List Tile
// Compact list showing specialties with undercoding/overcoding metrics
// Click to filter all tiles by specialty

import React, { useState, useMemo, forwardRef, useCallback, useEffect } from 'react';

import EMTileWrapper from './EMTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import CMXIcon from '@/components/ui/CMXIcon';
import { useEMContext } from '../context/EMContext';
import { useEMPatternsRaw, useEMBenchmark } from '../api/queries';
import { aggregateEMDataBySpecialty, buildBenchmarkLookup } from '../utils/emDataProcessor';
import { EM_TILE_TYPES } from '../constants/tileRegistry';

const EMSpecialtyListTile = forwardRef(({ 
  id, 
  title = "Specialty Breakdown", 
  style, 
  className, 
  isEditMode, 
  onRemove, 
  onTitleChange, 
  children, 
  ...gridProps 
}, ref) => {
  // Context
  const { 
    dataSource, 
    specialty, 
    setSpecialty, 
    emCategory, 
    showConflicts,
    setAllSpecialtyData,
    setDetailModalSpecialty,
  } = useEMContext();
  
  // Fetch data
  const { data: rawData, isLoading: rawLoading } = useEMPatternsRaw(dataSource);
  const { data: benchmarkData, isLoading: benchmarkLoading } = useEMBenchmark();
  
  // Build benchmark lookup
  const benchmarkLookup = useMemo(() => {
    return buildBenchmarkLookup(benchmarkData);
  }, [benchmarkData]);
  
  // Aggregate data by specialty
  const aggregatedData = useMemo(() => {
    const filters = { emCategory, showConflicts };
    return aggregateEMDataBySpecialty(rawData, filters, benchmarkLookup);
  }, [rawData, emCategory, showConflicts, benchmarkLookup]);
  
  // Store aggregated data in context for Summary tile to use
  useEffect(() => {
    if (aggregatedData && aggregatedData.length > 0) {
      setAllSpecialtyData(aggregatedData);
    }
  }, [aggregatedData, setAllSpecialtyData]);

  // Local state
  const [sortColumn, setSortColumn] = useState('undercoded_dollars');
  const [sortDirection, setSortDirection] = useState('desc');

  // Sorted data
  const sortedData = useMemo(() => {
    if (!aggregatedData || aggregatedData.length === 0) return [];

    return [...aggregatedData].sort((a, b) => {
      let aVal = a[sortColumn];
      let bVal = b[sortColumn];

      // Handle null/undefined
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
  }, [aggregatedData, sortColumn, sortDirection]);

  // Calculate stats for dataflow badge (cases, specialties, providers for popover)
  const stats = useMemo(() => {
    if (!sortedData || sortedData.length === 0) {
      return { count: 0, cases: 0, providers: 0 };
    }
    const totalCases = sortedData.reduce((sum, d) => sum + (d.txn_count || 0), 0);
    // Total unique providers across all specialties (sum provider_count would double-count; use rawData)
    let providers = 0;
    if (rawData && rawData.length > 0) {
      let filtered = rawData;
      if (emCategory) filtered = filtered.filter(r => r.em_category === emCategory);
      if (!showConflicts) {
        filtered = filtered.filter(r =>
          !r.flag_category_conflict && !r.flag_subcategory_conflict && !r.flag_level_conflict
        );
      }
      providers = new Set(filtered.map(r => r.billing_provider_name).filter(Boolean)).size;
    }
    return { count: sortedData.length, cases: totalCases, providers };
  }, [sortedData, rawData, emCategory, showConflicts]);

  // Handle sort
  const handleSort = useCallback((column) => {
    if (sortColumn === column) {
      setSortDirection(prev => prev === 'asc' ? 'desc' : 'asc');
    } else {
      setSortColumn(column);
      setSortDirection('desc');
    }
  }, [sortColumn]);

  // Handle specialty click
  const handleSpecialtyClick = useCallback((specialtyName) => {
    if (specialty === specialtyName) {
      // Clicking selected specialty clears the filter
      setSpecialty('');
    } else {
      setSpecialty(specialtyName);
    }
  }, [specialty, setSpecialty]);

  // Clear selection
  const handleClearSelection = useCallback(() => {
    setSpecialty('');
  }, [setSpecialty]);

  // Handle drill-down click
  const handleDrillDown = useCallback((row, e) => {
    e.stopPropagation(); // Prevent row click from firing
    setDetailModalSpecialty(row);
  }, [setDetailModalSpecialty]);

  // Sort icon
  const getSortIcon = (column) => {
    if (sortColumn !== column) {
      return <i className="bi bi-arrow-down-up text-muted ms-1" style={{ fontSize: '9px' }}></i>;
    }
    return sortDirection === 'asc' 
      ? <i className="bi bi-arrow-up text-primary ms-1" style={{ fontSize: '9px' }}></i>
      : <i className="bi bi-arrow-down text-primary ms-1" style={{ fontSize: '9px' }}></i>;
  };

  const isLoading = rawLoading || benchmarkLoading;

  return (
    <EMTileWrapper
      ref={ref}
      style={style}
      className={className}
      title={title}
      id={id}
      tileType={EM_TILE_TYPES.SPECIALTY_LIST}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      dataFlowBadge={
        <DataFlowBadge
          inputCount={stats.cases > 0 ? stats.cases : null}
          outputCount={stats.cases > 0 ? (specialty ? (sortedData.find(s => s.name === specialty)?.txn_count ?? 0) : stats.cases) : null}
          upstreamName="E/M Data"
          downstreamName="Summary & Providers"
          tileName={title}
          inputLabel="cases"
          outputLabel="cases"
          inputDetail={`${stats.providers.toLocaleString()} providers · ${stats.count} specialties`}
          outputDetail={specialty
            ? `${(sortedData.find(s => s.name === specialty)?.provider_count ?? 0).toLocaleString()} providers in ${specialty}`
            : `${stats.providers.toLocaleString()} providers · all specialties`
          }
          onClearOut={specialty ? handleClearSelection : null}
        />
      }
      {...gridProps}
    >
      <div className="d-flex flex-column h-100">
        {/* Loading state */}
        {isLoading && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="text-center text-muted">
              <div className="spinner-border spinner-border-sm mb-2" role="status">
                <span className="visually-hidden">Loading...</span>
              </div>
              <div className="small">Loading specialties...</div>
            </div>
          </div>
        )}

        {/* Empty state */}
        {!isLoading && (!sortedData || sortedData.length === 0) && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="text-center text-muted">
              <i className="bi bi-building d-block mb-2" style={{ fontSize: '2rem', opacity: 0.4 }}></i>
              <div>No specialties available</div>
              <div className="small">Data loading or filters too restrictive</div>
            </div>
          </div>
        )}

        {/* List */}
        {!isLoading && sortedData && sortedData.length > 0 && (
          <>
            {/* Header */}
            <div 
              className="d-flex align-items-center flex-shrink-0"
              style={{ 
                minHeight: '28px', 
                padding: '4px 8px', 
                paddingRight: 'calc(8px + 17px)', // Account for scrollbar width
                background: 'rgba(151, 61, 218, 0.04)',
                borderBottom: '1px solid var(--line, #e9ecef)',
              }}
            >
              <div 
                className="text-uppercase user-select-none d-flex align-items-center"
                style={{ flex: '1 1 0', minWidth: 0, cursor: 'pointer', fontSize: '9px', fontWeight: '600', letterSpacing: '0.5px', color: '#6c757d' }}
                onClick={() => handleSort('name')}
              >
                Specialty
                {getSortIcon('name')}
              </div>
              <div 
                className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                style={{ width: '70px', flexShrink: 0, cursor: 'pointer', fontSize: '9px', fontWeight: '600', letterSpacing: '0.5px', color: '#059669' }}
                onClick={() => handleSort('undercoded_dollars')}
                title="Undercoded $ (opportunity)"
              >
                Under
                {getSortIcon('undercoded_dollars')}
              </div>
              <div 
                className="text-uppercase user-select-none d-flex align-items-center justify-content-end"
                style={{ width: '70px', flexShrink: 0, cursor: 'pointer', fontSize: '9px', fontWeight: '600', letterSpacing: '0.5px', color: '#dc2626' }}
                onClick={() => handleSort('overcoded_dollars')}
                title="Overcoded $ (risk)"
              >
                Over
                {getSortIcon('overcoded_dollars')}
              </div>
              {/* Spacer for icon column */}
              <div style={{ width: '36px', flexShrink: 0 }}></div>
            </div>

            {/* List Body */}
            <div className="flex-grow-1 overflow-auto" style={{ fontSize: '11px' }}>
              {sortedData.map((row, idx) => {
                const isSelected = specialty === row.name;
                
                return (
                  <div 
                    key={row.name || idx} 
                    className="d-flex align-items-center"
                    style={{ 
                      minHeight: '36px', 
                      padding: '4px 8px',
                      cursor: 'pointer',
                      borderBottom: '1px solid #f0f0f0',
                      backgroundColor: isSelected ? 'rgba(151, 61, 218, 0.08)' : 'transparent',
                      transition: 'background-color 0.15s ease',
                    }}
                    onClick={() => handleSpecialtyClick(row.name)}
                    onMouseEnter={(e) => {
                      if (!isSelected) e.currentTarget.style.backgroundColor = 'rgba(0,0,0,0.02)';
                    }}
                    onMouseLeave={(e) => {
                      if (!isSelected) e.currentTarget.style.backgroundColor = 'transparent';
                    }}
                  >
                    <div className="d-flex align-items-center gap-1" style={{ flex: '1 1 0', minWidth: 0 }}>
                      {isSelected && (
                        <CMXIcon 
                          size={16} 
                          multicolor={true}
                          style={{ flexShrink: 0, alignSelf: 'center' }} 
                        />
                      )}
                      <div className="d-flex flex-column" style={{ minWidth: 0, flex: 1 }}>
                        <div 
                          className="fw-medium text-truncate" 
                          style={{ fontSize: '11px' }}
                          title={row.name}
                        >
                          {row.name}
                        </div>
                        <div className="text-muted text-truncate" style={{ fontSize: '9px' }}>
                          {row.txn_count.toLocaleString()} cases · {row.provider_count} providers
                        </div>
                      </div>
                    </div>
                    <div style={{ width: '70px', flexShrink: 0, textAlign: 'right' }}>
                      {row.undercoded_dollars > 0 ? (
                        <div style={{ fontSize: '10px', color: '#059669', fontWeight: '600' }}>
                          ${(row.undercoded_dollars / 1000).toFixed(0)}k
                        </div>
                      ) : (
                        <span className="text-muted" style={{ fontSize: '10px' }}>—</span>
                      )}
                    </div>
                    <div style={{ width: '70px', flexShrink: 0, textAlign: 'right' }}>
                      {row.overcoded_dollars > 0 ? (
                        <div style={{ fontSize: '10px', color: '#dc2626', fontWeight: '600' }}>
                          ${(row.overcoded_dollars / 1000).toFixed(0)}k
                        </div>
                      ) : (
                        <span className="text-muted" style={{ fontSize: '10px' }}>—</span>
                      )}
                    </div>
                    <div 
                      style={{ width: '36px', flexShrink: 0, textAlign: 'center' }}
                      onClick={(e) => handleDrillDown(row, e)}
                    >
                      <button
                        className="btn btn-link p-0"
                        style={{ 
                          color: '#6c757d', 
                          fontSize: '13px',
                          transition: 'color 0.15s',
                        }}
                        title="View category breakdown"
                        onMouseEnter={(e) => e.currentTarget.style.color = 'var(--cmx-purple)'}
                        onMouseLeave={(e) => e.currentTarget.style.color = '#6c757d'}
                      >
                        <i className="bi bi-bar-chart"></i>
                      </button>
                    </div>
                  </div>
                );
              })}
            </div>

            {/* Footer */}
            <div 
              className="d-flex align-items-center justify-content-center px-2 flex-shrink-0 border-top"
              style={{ 
                minHeight: '24px', 
                backgroundColor: 'rgba(151, 61, 218, 0.04)',
                fontSize: '10px',
                color: '#6c757d',
              }}
            >
              <span className="fst-italic">
                Click specialty to filter · Click again to clear
              </span>
            </div>
          </>
        )}
      </div>
      {children}
    </EMTileWrapper>
  );
});

EMSpecialtyListTile.displayName = 'EMSpecialtyListTile';

export default EMSpecialtyListTile;
