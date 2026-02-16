// EMSummaryTile - Benchmark comparison visualization
// Shows actual vs CMS benchmark distribution of E/M levels

import React, { useState, useMemo, forwardRef, useEffect, useRef } from 'react';
import { Spinner } from 'react-bootstrap';
import * as d3 from 'd3';

import EMTileWrapper from './EMTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import { useEMPatternsRaw, useEMBenchmark } from '../api/queries';
import { useEMContext } from '../context/EMContext';
import { EM_TILE_TYPES } from '../constants/tileRegistry';

// Data source display names
const DATA_SOURCE_LABELS = {
  'HFHS': 'HFHS',
  'MGB': 'MGB',
};

// Level order for consistent display
const LEVEL_ORDER = ['low', 'med', 'high'];
const LEVEL_LABELS = { low: 'Low', med: 'Medium', high: 'High' };

// Colors - CMX brand colors with opacity for subtlety
const COLORS = {
  actual: '#973DDA',      // CMX Purple (--cmx-purple)
  benchmark: '#FE6E4E',   // CMX Coral/Orange (--cmx-coral)
  actualOpacity: 0.65,
  benchmarkOpacity: 0.65,
  actualHoverOpacity: 0.85,
  benchmarkHoverOpacity: 0.85,
};

/**
 * Grouped bar chart component using D3
 */
const BenchmarkBarChart = ({ actualData, benchmarkData, height = 200, onHover }) => {
  const svgRef = useRef(null);
  const containerRef = useRef(null);
  const [dimensions, setDimensions] = useState({ width: 400, height });

  // Resize observer
  useEffect(() => {
    if (!containerRef.current) return;
    
    const resizeObserver = new ResizeObserver(entries => {
      for (const entry of entries) {
        const { width } = entry.contentRect;
        if (width > 0) {
          setDimensions({ width, height });
        }
      }
    });
    
    resizeObserver.observe(containerRef.current);
    return () => resizeObserver.disconnect();
  }, [height]);

  // Draw chart
  useEffect(() => {
    if (!svgRef.current || !actualData || !benchmarkData) return;

    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const margin = { top: 20, right: 20, bottom: 40, left: 50 };
    const width = dimensions.width - margin.left - margin.right;
    const chartHeight = dimensions.height - margin.top - margin.bottom;

    const g = svg
      .attr('width', dimensions.width)
      .attr('height', dimensions.height)
      .append('g')
      .attr('transform', `translate(${margin.left},${margin.top})`);

    // Prepare data
    const data = LEVEL_ORDER.map(level => ({
      level,
      actual: actualData[level] || 0,
      benchmark: benchmarkData[level] || 0,
    }));

    // Scales
    const x0 = d3.scaleBand()
      .domain(LEVEL_ORDER)
      .range([0, width])
      .padding(0.3);

    const x1 = d3.scaleBand()
      .domain(['actual', 'benchmark'])
      .range([0, x0.bandwidth()])
      .padding(0.1);

    const maxVal = Math.max(
      d3.max(data, d => d.actual) || 0,
      d3.max(data, d => d.benchmark) || 0,
      10
    );

    const y = d3.scaleLinear()
      .domain([0, Math.min(maxVal * 1.1, 100)])
      .range([chartHeight, 0]);

    // X axis
    g.append('g')
      .attr('transform', `translate(0,${chartHeight})`)
      .call(d3.axisBottom(x0).tickFormat(d => LEVEL_LABELS[d]))
      .selectAll('text')
      .style('font-size', '11px')
      .style('font-weight', '500');

    // Y axis
    g.append('g')
      .call(d3.axisLeft(y).ticks(5).tickFormat(d => `${d}%`))
      .selectAll('text')
      .style('font-size', '10px');

    // Y axis label
    g.append('text')
      .attr('transform', 'rotate(-90)')
      .attr('y', -40)
      .attr('x', -chartHeight / 2)
      .attr('text-anchor', 'middle')
      .style('font-size', '10px')
      .style('fill', '#6b7280')
      .text('% of Cases');

    // Grid lines
    g.append('g')
      .attr('class', 'grid')
      .call(d3.axisLeft(y).ticks(5).tickSize(-width).tickFormat(''))
      .selectAll('line')
      .style('stroke', '#e5e7eb')
      .style('stroke-dasharray', '2,2');

    g.selectAll('.grid .domain').remove();

    // Bars
    const levelGroups = g.selectAll('.level-group')
      .data(data)
      .join('g')
      .attr('class', 'level-group')
      .attr('transform', d => `translate(${x0(d.level)},0)`);

    // Actual bars
    levelGroups.append('rect')
      .attr('x', x1('actual'))
      .attr('y', d => y(d.actual))
      .attr('width', x1.bandwidth())
      .attr('height', d => chartHeight - y(d.actual))
      .attr('fill', COLORS.actual)
      .attr('opacity', COLORS.actualOpacity)
      .attr('rx', 2)
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        d3.select(this).attr('opacity', COLORS.actualHoverOpacity);
        onHover?.({
          type: 'bar',
          level: LEVEL_LABELS[d.level],
          actualPct: d.actual,
          benchmarkPct: d.benchmark,
          delta: d.actual - d.benchmark,
        });
      })
      .on('mouseleave', function() {
        d3.select(this).attr('opacity', COLORS.actualOpacity);
        onHover?.(null);
      });

    // Benchmark bars
    levelGroups.append('rect')
      .attr('x', x1('benchmark'))
      .attr('y', d => y(d.benchmark))
      .attr('width', x1.bandwidth())
      .attr('height', d => chartHeight - y(d.benchmark))
      .attr('fill', COLORS.benchmark)
      .attr('opacity', COLORS.benchmarkOpacity)
      .attr('rx', 2)
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        d3.select(this).attr('opacity', COLORS.benchmarkHoverOpacity);
        onHover?.({
          type: 'bar',
          level: LEVEL_LABELS[d.level],
          actualPct: d.actual,
          benchmarkPct: d.benchmark,
          delta: d.actual - d.benchmark,
        });
      })
      .on('mouseleave', function() {
        d3.select(this).attr('opacity', COLORS.benchmarkOpacity);
        onHover?.(null);
      });

    // Value labels on bars
    levelGroups.append('text')
      .attr('x', x1('actual') + x1.bandwidth() / 2)
      .attr('y', d => y(d.actual) - 4)
      .attr('text-anchor', 'middle')
      .style('font-size', '10px')
      .style('font-weight', '600')
      .style('fill', COLORS.actual)
      .style('opacity', 0.8)
      .text(d => d.actual > 0 ? `${d.actual.toFixed(1)}%` : '');

    levelGroups.append('text')
      .attr('x', x1('benchmark') + x1.bandwidth() / 2)
      .attr('y', d => y(d.benchmark) - 4)
      .attr('text-anchor', 'middle')
      .style('font-size', '10px')
      .style('font-weight', '600')
      .style('fill', COLORS.benchmark)
      .style('opacity', 0.8)
      .text(d => d.benchmark > 0 ? `${d.benchmark.toFixed(1)}%` : '');

  }, [actualData, benchmarkData, dimensions, onHover]);

  return (
    <div ref={containerRef} style={{ width: '100%', height }}>
      <svg ref={svgRef} />
    </div>
  );
};

/**
 * Deviation summary component
 */
const DeviationSummary = ({ actualData, benchmarkData }) => {
  const deviations = LEVEL_ORDER.map(level => ({
    level,
    diff: (actualData[level] || 0) - (benchmarkData[level] || 0),
  }));

  const significantDeviations = deviations.filter(d => Math.abs(d.diff) >= 5);

  if (significantDeviations.length === 0) {
    return (
      <div className="text-center py-2" style={{ fontSize: '11px', color: '#059669' }}>
        <i className="bi bi-check-circle me-1"></i>
        Distribution aligns with benchmark (within 5%)
      </div>
    );
  }

  return (
    <div className="d-flex justify-content-center gap-3 py-2" style={{ fontSize: '11px' }}>
      {deviations.map(({ level, diff }) => {
        if (Math.abs(diff) < 2) return null;
        const isHigh = diff > 0;
        const color = level === 'high' 
          ? (isHigh ? '#dc2626' : '#059669')  // High level: red if over, green if under
          : (isHigh ? '#f59e0b' : '#6b7280'); // Low/med: amber if over, gray if under
        
        return (
          <div key={level} style={{ color }}>
            <span className="fw-bold">{LEVEL_LABELS[level]}:</span>{' '}
            {isHigh ? '+' : ''}{diff.toFixed(1)}%
          </div>
        );
      })}
    </div>
  );
};

/**
 * Main EMSummaryTile component
 */
const EMSummaryTile = forwardRef(({ 
  id = 'em_summary_01',
  title = "E/M Summary", 
  style, 
  className, 
  isEditMode, 
  onRemove, 
  onTitleChange,
  onOpenSourceModal,
  children, 
  ...gridProps 
}, ref) => {
  // Context - use shared filters that propagate to Explorer and Provider List
  const { 
    dataSource, 
    selectedEntities,
    specialty: selectedSpecialty,
    subcategory: selectedSubcategory,
    emCategory,
    showConflicts,
    groupBy,
    clearFilters,
    allAggregatedData,
    allSpecialtyData,
  } = useEMContext();
  
  // Check if any filters are active
  const hasActiveFilters = selectedSpecialty || selectedSubcategory;
  const hasSelection = selectedEntities && selectedEntities.length > 0;
  
  // Hover state for footer tooltip
  const [hoverInfo, setHoverInfo] = useState(null);
  
  // Data fetching
  const { data: rawData, isLoading: isLoadingActual } = useEMPatternsRaw(dataSource);
  const { data: benchmarkData, isLoading: isLoadingBenchmark } = useEMBenchmark();

  // Input stats: total cases and providers from source (emCategory + showConflicts only)
  const inputStats = useMemo(() => {
    if (!rawData) return { caseCount: 0, providerCount: 0 };
    let filtered = rawData;
    if (emCategory) {
      filtered = filtered.filter(r => r.em_category === emCategory);
    }
    if (!showConflicts) {
      filtered = filtered.filter(r =>
        !r.flag_category_conflict &&
        !r.flag_subcategory_conflict &&
        !r.flag_level_conflict
      );
    }
    const entityKey = groupBy === 'provider' ? 'billing_provider_name' : 'username';
    const providers = new Set(filtered.map(r => r[entityKey]).filter(Boolean));
    const caseCount = filtered.reduce((sum, r) => {
      return sum + (r.case_count_low || 0) + (r.case_count_med || 0) + (r.case_count_high || 0);
    }, 0);
    return { caseCount, providerCount: providers.size };
  }, [rawData, emCategory, showConflicts, groupBy]);

  // Calculate output stats (cases and providers flowing to Explorer/Provider List)
  // Must match Explorer's filter logic exactly
  const outputStats = useMemo(() => {
    if (!rawData) return { entityCount: 0, caseCount: 0 };
    
    // Apply all the same filters Explorer uses
    let filtered = rawData;
    if (selectedSpecialty) {
      filtered = filtered.filter(r => r.note_specialty_designation === selectedSpecialty);
    }
    if (selectedSubcategory) {
      filtered = filtered.filter(r => r.em_subcategory === selectedSubcategory);
    }
    if (emCategory) {
      filtered = filtered.filter(r => r.em_category === emCategory);
    }
    if (!showConflicts) {
      filtered = filtered.filter(r => 
        !r.flag_category_conflict && 
        !r.flag_subcategory_conflict && 
        !r.flag_level_conflict
      );
    }
    
    // Count unique entities based on groupBy setting
    const entityKey = groupBy === 'provider' ? 'billing_provider_name' : 'username';
    const entities = new Set(filtered.map(r => r[entityKey]).filter(Boolean));
    
    // Sum cases
    const caseCount = filtered.reduce((sum, r) => {
      return sum + (r.case_count_low || 0) + (r.case_count_med || 0) + (r.case_count_high || 0);
    }, 0);
    
    return { entityCount: entities.size, caseCount };
  }, [rawData, selectedSpecialty, selectedSubcategory, emCategory, showConflicts, groupBy]);
  
  const isLoading = isLoadingActual || isLoadingBenchmark;

  // Filter actual data based on selection
  const filteredActualData = useMemo(() => {
    if (!rawData) return [];
    
    let filtered = rawData;
    
    // If entities are selected in Explorer, filter to those providers
    if (selectedEntities && selectedEntities.length > 0) {
      const selectedNames = new Set(selectedEntities.map(e => e.name || e.billing_provider_name));
      filtered = filtered.filter(r => selectedNames.has(r.billing_provider_name));
    }
    
    if (selectedSpecialty) {
      filtered = filtered.filter(r => r.note_specialty_designation === selectedSpecialty);
    }
    if (selectedSubcategory) {
      filtered = filtered.filter(r => r.em_subcategory === selectedSubcategory);
    }
    
    return filtered;
  }, [rawData, selectedEntities, selectedSpecialty, selectedSubcategory]);

  // Filter benchmark data based on selection
  const filteredBenchmarkData = useMemo(() => {
    if (!benchmarkData) return [];
    
    let filtered = benchmarkData;
    
    // Map specialty if selected (need to map from display name to CMS name)
    if (selectedSpecialty) {
      // Try to find matching CMS specialty (case-insensitive partial match)
      const upperSpecialty = selectedSpecialty.toUpperCase();
      filtered = filtered.filter(r => 
        r.cms_specialty && r.cms_specialty.toUpperCase().includes(upperSpecialty)
      );
    }
    if (selectedSubcategory) {
      filtered = filtered.filter(r => r.em_subcategory === selectedSubcategory);
    }
    
    return filtered;
  }, [benchmarkData, selectedSpecialty, selectedSubcategory]);

  // Calculate actual percentages by level (plus RVU totals)
  const actualPercentages = useMemo(() => {
    if (!filteredActualData || filteredActualData.length === 0) {
      return { low: 0, med: 0, high: 0, total: 0, totalRvu: 0, totalRvuDollars: 0 };
    }
    
    // Sum case counts by level and RVUs
    let low = 0, med = 0, high = 0;
    let totalRvu = 0, totalRvuDollars = 0;
    
    filteredActualData.forEach(row => {
      low += row.case_count_low || 0;
      med += row.case_count_med || 0;
      high += row.case_count_high || 0;
      totalRvu += row.total_rvu || 0;
      totalRvuDollars += row.total_rvu_dollars || 0;
    });
    
    const total = low + med + high;
    if (total === 0) return { low: 0, med: 0, high: 0, total: 0, totalRvu: 0, totalRvuDollars: 0 };
    
    return {
      low: (low / total) * 100,
      med: (med / total) * 100,
      high: (high / total) * 100,
      total,
      counts: { low, med, high },
      totalRvu,
      totalRvuDollars,
    };
  }, [filteredActualData]);

  // Calculate benchmark percentages by level (plus RVU totals)
  const benchmarkPercentages = useMemo(() => {
    if (!filteredBenchmarkData || filteredBenchmarkData.length === 0) {
      return { low: 0, med: 0, high: 0, total: 0, totalRvu: 0, totalRvuDollars: 0 };
    }
    
    // Sum benchmark counts by level and RVUs
    let low = 0, med = 0, high = 0;
    let totalRvu = 0, totalRvuDollars = 0;
    
    filteredBenchmarkData.forEach(row => {
      const count = row.benchmark_count || 0;
      if (row.em_level === 'low') low += count;
      else if (row.em_level === 'med') med += count;
      else if (row.em_level === 'high') high += count;
      totalRvu += row.benchmark_total_rvu || 0;
      totalRvuDollars += row.benchmark_total_dollars || 0;
    });
    
    const total = low + med + high;
    if (total === 0) return { low: 0, med: 0, high: 0, total: 0, totalRvu: 0, totalRvuDollars: 0 };
    
    return {
      low: (low / total) * 100,
      med: (med / total) * 100,
      high: (high / total) * 100,
      total,
      counts: { low, med, high },
      totalRvu,
      totalRvuDollars,
    };
  }, [filteredBenchmarkData]);

  // Calculate coding insights from filtered data
  // Uses SEPARATE under/over metrics (not netted out)
  // IMPORTANT: When specialty is filtered, use specialty-level data for accuracy
  const codingInsights = useMemo(() => {
    const actualTotal = actualPercentages.total || 0;
    const actualRvu = actualPercentages.totalRvu || 0;
    const actualDollars = actualPercentages.totalRvuDollars || 0;
    
    // Count providers from the data source (selection or all)
    const providerData = hasSelection ? selectedEntities : allAggregatedData;
    const totalProviders = providerData?.length || 0;
    
    // If a specialty is selected and we have specialty-level data, use that directly
    // This ensures the numbers match between Specialty Breakdown and Summary
    if (selectedSpecialty && allSpecialtyData && allSpecialtyData.length > 0) {
      const specialtyData = allSpecialtyData.find(s => s.name === selectedSpecialty || s.specialty === selectedSpecialty);
      
      if (specialtyData) {
        return {
          totalCases: actualTotal,
          totalProviders: specialtyData.provider_count || 0,
          actualRvu,
          actualDollars,
          undercoding: {
            providers: specialtyData.undercoded_cases > 0 ? specialtyData.provider_count : 0,
            cases: specialtyData.undercoded_cases || 0,
            dollarsMissed: specialtyData.undercoded_dollars || 0,
          },
          overcoding: {
            providers: specialtyData.overcoded_cases > 0 ? specialtyData.provider_count : 0,
            cases: specialtyData.overcoded_cases || 0,
            dollarsOver: specialtyData.overcoded_dollars || 0,
          },
          isSelection: hasSelection,
          hasFilters: true,
        };
      }
    }
    
    // Fall back to provider-level aggregation for unfiltered view or subcategory filter
    let undercodingProviders = 0;
    let totalUndercodedDollars = 0;
    let totalUndercodedCases = 0;
    
    let overcodingProviders = 0;
    let totalOvercodedDollars = 0;
    let totalOvercodedCases = 0;
    
    if (providerData && providerData.length > 0) {
      providerData.forEach(provider => {
        // If subcategory filter is active, filter provider
        if (selectedSubcategory && provider.subcategory_detail) {
          const subcatDetailArray = Array.isArray(provider.subcategory_detail) 
            ? provider.subcategory_detail 
            : (provider.subcategory_detail instanceof Map 
                ? Array.from(provider.subcategory_detail.values()) 
                : []);
          const subcatData = subcatDetailArray.find(s => s.subcategory === selectedSubcategory);
          if (!subcatData) return;
        }
        
        // Use the new separate under/over metrics from provider
        const underDollars = provider.undercoded_dollars || 0;
        const overDollars = provider.overcoded_dollars || 0;
        
        if (underDollars > 0) {
          undercodingProviders++;
          totalUndercodedDollars += underDollars;
          totalUndercodedCases += provider.undercoded_cases || 0;
        }
        
        if (overDollars > 0) {
          overcodingProviders++;
          totalOvercodedDollars += overDollars;
          totalOvercodedCases += provider.overcoded_cases || 0;
        }
      });
    }
    
    const useAggregateCalc = selectedSpecialty || selectedSubcategory;
    
    return {
      totalCases: actualTotal,
      totalProviders,
      actualRvu,
      actualDollars,
      undercoding: {
        providers: undercodingProviders,
        cases: totalUndercodedCases,
        dollarsMissed: totalUndercodedDollars,
      },
      overcoding: {
        providers: overcodingProviders,
        cases: totalOvercodedCases,
        dollarsOver: totalOvercodedDollars,
      },
      isSelection: hasSelection,
      hasFilters: useAggregateCalc,
    };
  }, [actualPercentages, selectedEntities, allAggregatedData, allSpecialtyData, hasSelection, selectedSpecialty, selectedSubcategory]);

  return (
    <EMTileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title}
      accent="purple"
      id={id}
      tileType={EM_TILE_TYPES.SUMMARY}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      dataFlowBadge={
        <DataFlowBadge
          inputCount={inputStats.caseCount}
          outputCount={outputStats.caseCount}
          upstreamName="E/M Data"
          downstreamName="Explorer & Providers"
          tileName="E/M Summary"
          inputLabel="cases"
          outputLabel="cases"
          inputDetail={`${inputStats.providerCount.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}`}
          outputDetail={`${outputStats.entityCount.toLocaleString()} ${groupBy === 'provider' ? 'providers' : 'coders'}${hasActiveFilters ? ` (${selectedSpecialty || 'All'} / ${selectedSubcategory || 'All'})` : ''}`}
          onClearOut={hasActiveFilters ? clearFilters : null}
        />
      }
      actions={
        <button 
          className="btn-icon-border"
          onClick={onOpenSourceModal}
          title={`Data Source: ${DATA_SOURCE_LABELS[dataSource] || dataSource}`}
        >
          <i className="bi bi-folder2-open"></i>
        </button>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column">
        {/* Stats Bar - Cases, Providers, Specialties */}
        <div 
          className="tile-legend-bar d-flex align-items-center justify-content-center flex-shrink-0 px-3 border-bottom"
          style={{ 
            minHeight: '32px', 
            backgroundColor: 'rgba(151, 61, 218, 0.04)',
            fontSize: '11px',
          }}
        >
          <div className="d-flex align-items-center gap-3">
            <span>
              <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>
                {codingInsights.totalCases.toLocaleString()}
              </span>
              <span className="text-muted ms-1">cases</span>
            </span>
            <span className="text-muted">|</span>
            <span>
              <span className="fw-bold">{codingInsights.totalProviders.toLocaleString()}</span>
              <span className="text-muted ms-1">providers</span>
            </span>
            <span className="text-muted">|</span>
            {selectedSpecialty ? (
              <span className="fw-medium" style={{ color: 'var(--cmx-purple)' }}>
                {selectedSpecialty}
              </span>
            ) : (
              <span>
                <span className="fw-bold">{allSpecialtyData?.length || 0}</span>
                <span className="text-muted ms-1">specialties</span>
              </span>
            )}
          </div>
        </div>

        {/* Main Content */}
        <div className="flex-grow-1 d-flex flex-column p-2">
          {/* Content */}
          {isLoading ? (
            <div className="flex-grow-1 d-flex align-items-center justify-content-center">
              <Spinner size="sm" />
            </div>
          ) : (
            <div className="flex-grow-1 d-flex flex-column">
              {/* Chart */}
              <div className="flex-shrink-0" style={{ height: 160 }}>
                <BenchmarkBarChart 
                  actualData={actualPercentages}
                  benchmarkData={benchmarkPercentages}
                  height={160}
                  onHover={setHoverInfo}
                />
              </div>
              
              {/* Color Legend - between chart and KPIs */}
              <div className="d-flex align-items-center justify-content-center gap-4 py-2" style={{ fontSize: '11px' }}>
                <span className="d-flex align-items-center gap-1">
                  <span style={{ width: 10, height: 10, backgroundColor: 'var(--cmx-purple)', opacity: 0.65, borderRadius: 2 }}></span>
                  <span className="text-muted">Actual</span>
                </span>
                <span className="d-flex align-items-center gap-1">
                  <span style={{ width: 10, height: 10, backgroundColor: 'var(--cmx-coral)', opacity: 0.65, borderRadius: 2 }}></span>
                  <span className="text-muted">CMS Benchmark</span>
                </span>
              </div>
              
              {/* Insight Cards - Total Value, Opportunity, Compliance Risk */}
              <div className="flex-grow-1 d-flex gap-2 align-items-center">
                {/* Total Value Card */}
                <div 
                  className="flex-grow-1 d-flex align-items-center justify-content-center py-2 px-3 rounded text-center"
                  style={{ 
                    backgroundColor: 'rgba(151, 61, 218, 0.08)',
                    border: '1px solid rgba(151, 61, 218, 0.2)',
                    transition: 'background-color 0.15s',
                  }}
                  onMouseEnter={() => setHoverInfo({
                    type: 'totalValue',
                    cases: codingInsights.totalCases,
                    dollars: codingInsights.actualDollars,
                    rvu: codingInsights.actualRvu,
                  })}
                  onMouseLeave={() => setHoverInfo(null)}
                >
                  <div>
                    <div className="fw-bold" style={{ fontSize: '14px', color: 'var(--cmx-purple)' }}>
                      ${codingInsights.actualDollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                    </div>
                    <div className="text-muted" style={{ fontSize: '9px' }}>
                      Total Value
                    </div>
                  </div>
                </div>

                {/* Opportunity Card */}
                <div 
                  className="flex-grow-1 d-flex align-items-center justify-content-center py-2 px-3 rounded text-center"
                  style={{ 
                    backgroundColor: codingInsights.undercoding.dollarsMissed > 0 ? 'rgba(5, 150, 105, 0.08)' : 'rgba(0,0,0,0.03)',
                    border: codingInsights.undercoding.dollarsMissed > 0 ? '1px solid rgba(5, 150, 105, 0.2)' : '1px solid transparent',
                    cursor: codingInsights.undercoding.dollarsMissed > 0 ? 'help' : 'default',
                    transition: 'background-color 0.15s',
                  }}
                  onMouseEnter={() => codingInsights.undercoding.dollarsMissed > 0 && setHoverInfo({
                    type: 'undercoding',
                    providers: codingInsights.undercoding.providers,
                    cases: codingInsights.undercoding.cases,
                    dollarsMissed: codingInsights.undercoding.dollarsMissed,
                  })}
                  onMouseLeave={() => setHoverInfo(null)}
                >
                  {codingInsights.undercoding.dollarsMissed > 0 ? (
                    <div>
                      <div className="fw-bold" style={{ fontSize: '14px', color: '#059669' }}>
                        ${codingInsights.undercoding.dollarsMissed.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                      </div>
                      <div className="text-muted" style={{ fontSize: '9px', lineHeight: 1.2 }}>Opportunity</div>
                    </div>
                  ) : (
                    <div className="text-muted" style={{ fontSize: '10px' }}>
                      <div className="fw-medium">—</div>
                      <div style={{ fontSize: '9px', lineHeight: 1.2 }}>Opportunity</div>
                    </div>
                  )}
                </div>
                
                {/* Compliance Risk Card */}
                <div 
                  className="flex-grow-1 d-flex align-items-center justify-content-center py-2 px-3 rounded text-center"
                  style={{ 
                    backgroundColor: codingInsights.overcoding.dollarsOver > 0 ? 'rgba(220, 38, 38, 0.08)' : 'rgba(0,0,0,0.03)',
                    border: codingInsights.overcoding.dollarsOver > 0 ? '1px solid rgba(220, 38, 38, 0.2)' : '1px solid transparent',
                    cursor: codingInsights.overcoding.dollarsOver > 0 ? 'help' : 'default',
                    transition: 'background-color 0.15s',
                  }}
                  onMouseEnter={() => codingInsights.overcoding.dollarsOver > 0 && setHoverInfo({
                    type: 'overcoding',
                    providers: codingInsights.overcoding.providers,
                    cases: codingInsights.overcoding.cases,
                    dollarsOver: codingInsights.overcoding.dollarsOver,
                  })}
                  onMouseLeave={() => setHoverInfo(null)}
                >
                  {codingInsights.overcoding.dollarsOver > 0 ? (
                    <div>
                      <div className="fw-bold" style={{ fontSize: '14px', color: '#dc2626' }}>
                        ${codingInsights.overcoding.dollarsOver.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                      </div>
                      <div className="text-muted" style={{ fontSize: '9px', lineHeight: 1.2 }}>Compliance Risk</div>
                    </div>
                  ) : (
                    <div className="text-muted" style={{ fontSize: '10px' }}>
                      <div className="fw-medium">—</div>
                      <div style={{ fontSize: '9px', lineHeight: 1.2 }}>Compliance Risk</div>
                    </div>
                  )}
                </div>
              </div>
            </div>
          )}
        </div>

        {/* Footer - Contextual tooltip info bar */}
        <div 
          className="tile-info-tooltip-bar d-flex align-items-center justify-content-center px-3 border-top flex-shrink-0"
          style={{ minHeight: '28px' }}
        >
          <span className="info-instruction fst-italic text-muted" style={{ fontSize: '11px' }}>
            {hoverInfo ? (
              hoverInfo.type === 'totalValue' ? (
                <span className="text-dark">
                  <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>{hoverInfo.cases?.toLocaleString() || 0}</span> cases
                  <span className="text-muted mx-2">→</span>
                  <span className="fw-bold">{hoverInfo.rvu?.toLocaleString(undefined, { maximumFractionDigits: 0 }) || 0}</span> RVUs
                  <span className="text-muted mx-2">→</span>
                  <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>${hoverInfo.dollars?.toLocaleString(undefined, { maximumFractionDigits: 0 }) || 0}</span> total value
                </span>
              ) : hoverInfo.type === 'undercoding' ? (
                <span className="text-dark">
                  <span className="fw-bold" style={{ color: '#059669' }}>{hoverInfo.providers}</span> providers undercoding
                  <span className="text-muted mx-2">—</span>
                  <span className="fw-bold">{hoverInfo.cases?.toLocaleString() || 0}</span> cases below benchmark
                  <span className="text-muted mx-2">→</span>
                  <span className="fw-bold" style={{ color: '#059669' }}>${hoverInfo.dollarsMissed.toLocaleString(undefined, { maximumFractionDigits: 0 })}</span> opportunity
                </span>
              ) : hoverInfo.type === 'overcoding' ? (
                <span className="text-dark">
                  <span className="fw-bold" style={{ color: '#dc2626' }}>{hoverInfo.providers}</span> providers overcoding
                  <span className="text-muted mx-2">—</span>
                  <span className="fw-bold">{hoverInfo.cases?.toLocaleString() || 0}</span> cases above benchmark
                  <span className="text-muted mx-2">→</span>
                  <span className="fw-bold" style={{ color: '#dc2626' }}>${hoverInfo.dollarsOver.toLocaleString(undefined, { maximumFractionDigits: 0 })}</span> compliance risk
                </span>
              ) : hoverInfo.type === 'bar' ? (
                <span className="text-dark">
                  <span className="fw-bold">{hoverInfo.level}</span> E/M Level
                  <span className="text-muted mx-2">—</span>
                  Actual: <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>{hoverInfo.actualPct?.toFixed(1)}%</span>
                  <span className="text-muted mx-2">vs</span>
                  Benchmark: <span className="fw-bold" style={{ color: 'var(--cmx-coral)' }}>{hoverInfo.benchmarkPct?.toFixed(1)}%</span>
                  <span className="text-muted mx-2">|</span>
                  Δ <span className="fw-bold" style={{ color: hoverInfo.delta > 0 ? '#dc2626' : hoverInfo.delta < 0 ? '#059669' : '#6b7280' }}>
                    {hoverInfo.delta > 0 ? '+' : ''}{hoverInfo.delta?.toFixed(1)}%
                  </span>
                </span>
              ) : null
            ) : codingInsights.isSelection ? (
              <span>
                Showing <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>{codingInsights.totalProviders}</span> selected {groupBy === 'provider' ? 'providers' : 'coders'}
                <span className="text-muted mx-2">|</span>
                Hover over cards for details
              </span>
            ) : (
              'Select specialty or subcategory to filter all tiles, or hover for details'
            )}
          </span>
        </div>
      </div>
      {children}
    </EMTileWrapper>
  );
});

EMSummaryTile.displayName = 'EMSummaryTile';

export default EMSummaryTile;

