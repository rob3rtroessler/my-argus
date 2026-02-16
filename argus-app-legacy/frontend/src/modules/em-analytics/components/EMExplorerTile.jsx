// E/M Explorer Tile
// Scatter plot with histograms for provider/coder EM pattern analysis

import React, { useState, useMemo, forwardRef, useCallback, useRef } from 'react';
import { Spinner, Form, Dropdown } from 'react-bootstrap';

import EMTileWrapper from './EMTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import EMScatterChart from './charts/EMScatterChart';
import { useEMPatternsRaw, useEMFilterOptions, useEMBenchmark } from '../api/queries';
import { useEMContext } from '../context/EMContext';
import { 
  aggregateEMData, 
  aggregateEMDataWithBenchmark,
  buildBenchmarkLookup,
  calculateSummaryStats, 
  filterByMinTransactions 
} from '../utils/emDataProcessor';
import { EM_TILE_TYPES } from '../constants/tileRegistry';

// Data source display names
const DATA_SOURCE_LABELS = {
  'HFHS': 'HFHS',
  'MGB': 'MGB',
};

const EMExplorerTile = forwardRef(({ 
  id, 
  title = "E/M Explorer", 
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
    emCategory,
    setEmCategory,
    subcategory,
    setSubcategory,
    specialty,
    setSpecialty,
    groupBy,
    setGroupBy,
    showBenchmarks,
    setShowBenchmarks,
    showConflicts,
    setShowConflicts,
    updateSelection,
    selectedEntities,
    clearSelection,
    setAllAggregatedData,
  } = useEMContext();

  // Calculate selection stats for dataflow badge (outbound)
  const selectionStats = useMemo(() => {
    if (!selectedEntities || selectedEntities.length === 0) {
      return { count: 0, cases: 0 };
    }
    const totalCases = selectedEntities.reduce((sum, d) => sum + (d.txn_count || 0), 0);
    return { count: selectedEntities.length, cases: totalCases };
  }, [selectedEntities]);

  // Ref for chart to clear brushes
  const chartRef = useRef(null);

  // Local state
  const [minTransactions, setMinTransactions] = useState(0);
  const [showSettings, setShowSettings] = useState(false);
  const [hoveredEntity, setHoveredEntity] = useState(null);

  // Clear selection AND brushes
  const handleClearAll = useCallback(() => {
    clearSelection();
    chartRef.current?.clearBrushes();
  }, [clearSelection]);

  // Data fetching - uses dataSource from context
  const { data: rawData, isLoading: isLoadingData } = useEMPatternsRaw(dataSource);
  const { data: filterOptions } = useEMFilterOptions(dataSource);
  const { data: benchmarkData } = useEMBenchmark();

  // Build benchmark lookup for expected average calculations
  const benchmarkLookup = useMemo(() => {
    return buildBenchmarkLookup(benchmarkData);
  }, [benchmarkData]);

  // Aggregate data based on filters (with benchmark comparison) - BEFORE min transactions filter
  const aggregatedDataUnfiltered = useMemo(() => {
    if (!rawData || rawData.length === 0) return [];
    
    // Use enhanced aggregation that includes expected averages
    return aggregateEMDataWithBenchmark(rawData, groupBy, {
      emCategory,
      subcategory,
      specialty,
      showConflicts,
    }, benchmarkLookup);
  }, [rawData, groupBy, emCategory, subcategory, specialty, showConflicts, benchmarkLookup]);

  // Apply min transactions filter for visualization
  const aggregatedData = useMemo(() => {
    return filterByMinTransactions(aggregatedDataUnfiltered, minTransactions);
  }, [aggregatedDataUnfiltered, minTransactions]);

  // Update context with all aggregated data (for Provider List default view)
  React.useEffect(() => {
    setAllAggregatedData(aggregatedData);
  }, [aggregatedData, setAllAggregatedData]);

  // Calculate inbound stats from unfiltered aggregated data (what comes from Summary)
  const inboundStats = useMemo(() => {
    if (!aggregatedDataUnfiltered || aggregatedDataUnfiltered.length === 0) {
      return { count: 0, cases: 0 };
    }
    const totalCases = aggregatedDataUnfiltered.reduce((sum, d) => sum + (d.txn_count || 0), 0);
    return { count: aggregatedDataUnfiltered.length, cases: totalCases };
  }, [aggregatedDataUnfiltered]);

  // Summary stats
  const summaryStats = useMemo(() => {
    return calculateSummaryStats(aggregatedData);
  }, [aggregatedData]);

  // Handle brush selection from scatter chart
  const handleBrushSelection = useCallback((selectedEntities) => {
    updateSelection(selectedEntities, 'brush');
  }, [updateSelection]);

  // Handle point click
  const handlePointClick = useCallback((entity) => {
    updateSelection([entity], 'click');
  }, [updateSelection]);

  // Handle hover
  const handleHover = useCallback((entity) => {
    setHoveredEntity(entity);
  }, []);

  // Loading state
  if (isLoadingData) {
    return (
      <EMTileWrapper
        ref={ref}
        style={style}
        className={className}
        title={title}
        id={id}
        tileType={EM_TILE_TYPES.EXPLORER}
        isEditMode={isEditMode}
        onRemove={onRemove}
        onTitleChange={onTitleChange}
        {...gridProps}
      >
        <div className="d-flex align-items-center justify-content-center h-100">
          <div className="text-center">
            <Spinner animation="border" size="sm" style={{ color: 'var(--cmx-purple)' }} />
            <div className="small text-muted mt-2">Loading E/M data...</div>
          </div>
        </div>
      </EMTileWrapper>
    );
  }

  return (
    <EMTileWrapper
      ref={ref}
      style={style}
      className={className}
      title={title}
      id={id}
      tileType={EM_TILE_TYPES.EXPLORER}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      dataFlowBadge={
        <DataFlowBadge
          inputCount={inboundStats.cases > 0 ? inboundStats.cases : null}
          outputCount={inboundStats.cases > 0 ? (selectedEntities?.length > 0 ? selectionStats.cases : inboundStats.cases) : null}
          upstreamName="E/M Summary"
          downstreamName="Provider Breakdown"
          tileName="E/M Explorer"
          inputLabel="cases"
          outputLabel="cases"
          inputDetail={`${inboundStats.count.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}`}
          outputDetail={selectedEntities?.length > 0
            ? `${selectionStats.count.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}`
            : `${inboundStats.count.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}`
          }
          onClearOut={selectedEntities?.length > 0 ? handleClearAll : null}
        />
      }
      actions={
        <div className="d-flex align-items-center gap-1">
          {/* Settings Dropdown */}
          <Dropdown show={showSettings} onToggle={setShowSettings} align="end">
            <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent">
              <button 
                className={`btn-icon-border ${showSettings ? 'bg-light text-primary border-primary' : ''}`}
                onClick={() => setShowSettings(!showSettings)}
                title="Filter Settings"
              >
                <i className="bi bi-sliders"></i>
              </button>
            </Dropdown.Toggle>
          <Dropdown.Menu 
            className="shadow"
            style={{ 
              minWidth: '280px', 
              border: '1px solid #e9ecef',
              borderRadius: '6px',
            }}
          >
            <div className="px-3 py-2">
              {/* Group By */}
              <div className="mb-3">
                <div className="small fw-bold text-uppercase mb-2" style={{ color: 'var(--cmx-purple)', fontSize: '10px' }}>
                  Aggregate By
                </div>
                <div className="btn-group w-100" role="group">
                  <input
                    type="radio"
                    className="btn-check"
                    name={`${id}_groupBy`}
                    id={`${id}_groupBy_provider`}
                    checked={groupBy === 'provider'}
                    onChange={() => setGroupBy('provider')}
                  />
                  <label className="btn btn-sm btn-outline-secondary w-50" htmlFor={`${id}_groupBy_provider`}>
                    Provider
                  </label>
                  <input
                    type="radio"
                    className="btn-check"
                    name={`${id}_groupBy`}
                    id={`${id}_groupBy_coder`}
                    checked={groupBy === 'coder'}
                    onChange={() => setGroupBy('coder')}
                  />
                  <label className="btn btn-sm btn-outline-secondary w-50" htmlFor={`${id}_groupBy_coder`}>
                    Coder
                  </label>
                </div>
              </div>

              {/* EM Category */}
              <div className="mb-3">
                <div className="small fw-bold text-uppercase mb-1" style={{ color: 'var(--cmx-purple)', fontSize: '10px' }}>
                  EM Category
                </div>
                <Form.Select
                  size="sm"
                  value={emCategory}
                  onChange={(e) => setEmCategory(e.target.value)}
                  style={{ fontSize: '12px' }}
                >
                  <option value="">All Categories</option>
                  {filterOptions?.categories?.map(cat => (
                    <option key={cat} value={cat}>{cat}</option>
                  ))}
                </Form.Select>
              </div>

              {/* Specialty */}
              <div className="mb-3">
                <div className="small fw-bold text-uppercase mb-1" style={{ color: 'var(--cmx-purple)', fontSize: '10px' }}>
                  Specialty
                </div>
                <Form.Select
                  size="sm"
                  value={specialty}
                  onChange={(e) => setSpecialty(e.target.value)}
                  style={{ fontSize: '12px' }}
                >
                  <option value="">All Specialties</option>
                  {filterOptions?.specialties?.map(spec => (
                    <option key={spec} value={spec}>{spec}</option>
                  ))}
                </Form.Select>
              </div>

              {/* Min Transactions */}
              <div className="mb-3">
                <div className="small fw-bold text-uppercase mb-1" style={{ color: 'var(--cmx-purple)', fontSize: '10px' }}>
                  Min Cases
                </div>
                <Form.Control
                  type="number"
                  size="sm"
                  min={0}
                  value={minTransactions}
                  onChange={(e) => setMinTransactions(parseInt(e.target.value) || 0)}
                  style={{ fontSize: '12px' }}
                />
              </div>

              {/* Options */}
              <div className="mb-2">
                <Form.Check
                  type="switch"
                  id={`${id}_showBenchmarks`}
                  label="Show Benchmarks"
                  checked={showBenchmarks}
                  onChange={(e) => setShowBenchmarks(e.target.checked)}
                  style={{ fontSize: '12px' }}
                />
              </div>
              <div>
                <Form.Check
                  type="switch"
                  id={`${id}_showConflicts`}
                  label="Include Conflicts"
                  checked={showConflicts}
                  onChange={(e) => setShowConflicts(e.target.checked)}
                  style={{ fontSize: '12px' }}
                />
              </div>
            </div>
          </Dropdown.Menu>
        </Dropdown>
        </div>
      }
      {...gridProps}
    >
      <div className="d-flex flex-column h-100">
        {/* Summary Bar */}
        <div 
          className="d-flex align-items-center px-3 py-2 border-bottom"
          style={{ backgroundColor: 'rgba(151, 61, 218, 0.04)', minHeight: '36px' }}
        >
          <div className="d-flex align-items-center gap-3" style={{ fontSize: '11px' }}>
            <span>
              <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>
                {summaryStats.entityCount.toLocaleString()}
              </span>
              <span className="text-muted ms-1">{groupBy === 'provider' ? 'Providers' : 'Coders'}</span>
            </span>
            <span className="text-muted">|</span>
            <span>
              <span className="fw-bold">{summaryStats.totalCases.toLocaleString()}</span>
              <span className="text-muted ms-1">Cases</span>
            </span>
            <span className="text-muted">|</span>
            <span>
              <span className="fw-bold">{summaryStats.avgSeverity.toFixed(2)}</span>
              <span className="text-muted ms-1">Avg E/M</span>
            </span>
            {summaryStats.totalRvu > 0 && (
              <>
                <span className="text-muted">|</span>
                <span>
                  <span className="fw-bold">{summaryStats.totalRvu.toLocaleString(undefined, { maximumFractionDigits: 0 })}</span>
                  <span className="text-muted ms-1">RVUs</span>
                </span>
                <span className="text-muted">|</span>
                <span>
                  <span className="fw-bold">${summaryStats.totalRvuDollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}</span>
                  <span className="text-muted ms-1">Value</span>
                </span>
              </>
            )}
          </div>
        </div>

        {/* Chart Area */}
        <div className="flex-grow-1 p-2" style={{ minHeight: 0 }}>
          {aggregatedData.length === 0 ? (
            <div className="d-flex align-items-center justify-content-center h-100">
              <div className="text-center text-muted">
                <i className="bi bi-scatter-chart d-block mb-2" style={{ fontSize: '2rem', opacity: 0.4 }}></i>
                <div>No data available</div>
                <div className="small">Try adjusting your filters</div>
              </div>
            </div>
          ) : (
            <EMScatterChart
              ref={chartRef}
              data={aggregatedData}
              groupBy={groupBy}
              showBenchmarks={showBenchmarks}
              onBrush={handleBrushSelection}
              onClick={handlePointClick}
              onHover={handleHover}
              selectedEntities={selectedEntities}
            />
          )}
        </div>

        {/* Footer - Info bar */}
        <div 
          className="d-flex align-items-center justify-content-center px-3 border-top flex-shrink-0"
          style={{ 
            backgroundColor: 'rgba(151, 61, 218, 0.04)', 
            minHeight: '28px',
            fontSize: '11px',
            color: '#6c757d',
          }}
        >
          {hoveredEntity ? (
            <span className="text-dark">
              <strong>{hoveredEntity.name}</strong>
              <span className="text-muted mx-2">—</span>
              {hoveredEntity.txn_count.toLocaleString()} cases
              <span className="text-muted mx-2">|</span>
              E/M {hoveredEntity.avg_severity.toFixed(2)}
              {hoveredEntity.expected_avg_severity != null && (
                <span style={{ color: hoveredEntity.severity_delta > 0.05 ? '#dc2626' : hoveredEntity.severity_delta < -0.05 ? '#059669' : '#6b7280' }}>
                  {' '}({hoveredEntity.severity_delta > 0 ? '+' : ''}{(hoveredEntity.severity_delta * 50).toFixed(0)}%)
                </span>
              )}
              {hoveredEntity.total_rvu > 0 && (
                <>
                  <span className="text-muted mx-2">|</span>
                  <span>{hoveredEntity.total_rvu.toFixed(1)} RVUs</span>
                  {hoveredEntity.rvu_delta != null && (
                    <span style={{ color: hoveredEntity.rvu_delta > 0 ? '#dc2626' : hoveredEntity.rvu_delta < 0 ? '#059669' : '#6b7280' }}>
                      {' '}({hoveredEntity.rvu_delta > 0 ? '+' : ''}{hoveredEntity.rvu_delta.toFixed(1)})
                    </span>
                  )}
                </>
              )}
            </span>
          ) : selectionStats.count > 0 ? (
            <span className="text-dark">
              <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>{selectionStats.count}</span> {groupBy === 'provider' ? 'providers' : 'coders'} selected
              <span className="text-muted mx-2">|</span>
              <span className="fw-bold">{selectionStats.cases.toLocaleString()}</span> cases
              <span className="text-muted mx-2">|</span>
              <span className="fw-bold">{(selectedEntities.reduce((sum, d) => sum + d.avg_severity, 0) / selectedEntities.length).toFixed(2)}</span> avg E/M
            </span>
          ) : (
            <span className="fst-italic">
              Brush to select {groupBy === 'provider' ? 'providers' : 'coders'}, or hover for details
            </span>
          )}
        </div>
      </div>
      {children}
    </EMTileWrapper>
  );
});

EMExplorerTile.displayName = 'EMExplorerTile';

export default EMExplorerTile;
