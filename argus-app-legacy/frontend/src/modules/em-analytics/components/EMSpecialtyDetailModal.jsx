// EMSpecialtyDetailModal - Specialty E/M breakdown by subcategory
// Shows actual vs benchmark comparison for subcategories within a specialty

import React, { useMemo, useRef, useEffect } from 'react';
import { Modal } from 'react-bootstrap';
import * as d3 from 'd3';

// Colors - CMX brand colors with opacity
const COLORS = {
  actual: '#973DDA',
  benchmark: '#FE6E4E',
  actualOpacity: 0.65,
  benchmarkOpacity: 0.65,
  undercoding: '#059669',
  overcoding: '#dc2626',
};

/**
 * Mini bar chart for a single subcategory
 */
const SubcategoryChart = ({ actualData, benchmarkData, width = 200, height = 80 }) => {
  const svgRef = useRef(null);

  useEffect(() => {
    if (!svgRef.current) return;

    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const margin = { top: 6, right: 8, bottom: 18, left: 30 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    const g = svg
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('transform', `translate(${margin.left},${margin.top})`);

    // Prepare data
    const levels = ['low', 'med', 'high'];
    const levelLabels = { low: 'L', med: 'M', high: 'H' };
    
    const data = levels.map(level => ({
      level,
      actual: actualData[level] || 0,
      benchmark: benchmarkData[level] || 0,
    }));

    // Scales
    const x0 = d3.scaleBand()
      .domain(levels)
      .range([0, chartWidth])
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
      .domain([0, Math.min(maxVal * 1.15, 100)])
      .range([chartHeight, 0]);

    // X axis
    g.append('g')
      .attr('transform', `translate(0,${chartHeight})`)
      .call(d3.axisBottom(x0).tickFormat(d => levelLabels[d]))
      .selectAll('text')
      .style('font-size', '9px');

    // Y axis
    g.append('g')
      .call(d3.axisLeft(y).ticks(3).tickFormat(d => `${d}%`))
      .selectAll('text')
      .style('font-size', '8px');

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
      .attr('rx', 1);

    // Benchmark bars
    levelGroups.append('rect')
      .attr('x', x1('benchmark'))
      .attr('y', d => y(d.benchmark))
      .attr('width', x1.bandwidth())
      .attr('height', d => chartHeight - y(d.benchmark))
      .attr('fill', COLORS.benchmark)
      .attr('opacity', COLORS.benchmarkOpacity)
      .attr('rx', 1);

  }, [actualData, benchmarkData, width, height]);

  return <svg ref={svgRef} />;
};

/**
 * Main Modal Component
 */
const EMSpecialtyDetailModal = ({ 
  show, 
  onHide, 
  specialty, // The specialty data object from allSpecialtyData
  benchmarkLookup,
}) => {
  // Get subcategory breakdown from the specialty object
  const subcategoryBreakdown = useMemo(() => {
    if (!specialty || !specialty.subcategory_breakdown) return [];
    
    // Add percentages to each subcategory
    return specialty.subcategory_breakdown.map(subcat => ({
      ...subcat,
      pct_low: subcat.total > 0 ? (subcat.low / subcat.total) * 100 : 0,
      pct_med: subcat.total > 0 ? (subcat.med / subcat.total) * 100 : 0,
      pct_high: subcat.total > 0 ? (subcat.high / subcat.total) * 100 : 0,
      avg_severity: subcat.total > 0 
        ? (subcat.low * 1 + subcat.med * 2 + subcat.high * 3) / subcat.total 
        : 0,
    }));
  }, [specialty]);

  // Get benchmark data for a subcategory (for display in charts)
  const getBenchmarkForSubcategory = (specialtyName, subcategory) => {
    if (!benchmarkLookup || benchmarkLookup.size === 0) {
      return { pct_low: 0, pct_med: 0, pct_high: 0, total: 0 };
    }
    
    // Try exact match first
    let key = `${specialtyName}|${subcategory}`;
    let benchmark = benchmarkLookup.get(key);
    
    if (benchmark) return benchmark;
    
    // Try case-insensitive match
    const upperSpecialty = (specialtyName || '').toUpperCase();
    for (const [k, v] of benchmarkLookup) {
      if (k.toUpperCase().includes(upperSpecialty) && k.includes(subcategory)) {
        return v;
      }
    }
    
    // Fall back to just subcategory match (aggregate across specialties)
    let fallback = { low: 0, med: 0, high: 0, total: 0, rvu: 0, rvu_dollars: 0 };
    for (const [k, v] of benchmarkLookup) {
      if (k.endsWith(`|${subcategory}`)) {
        fallback.low += v.low || 0;
        fallback.med += v.med || 0;
        fallback.high += v.high || 0;
        fallback.total += v.total || 0;
        fallback.rvu += v.rvu || 0;
        fallback.rvu_dollars += v.rvu_dollars || 0;
      }
    }
    
    if (fallback.total > 0) {
      return {
        pct_low: (fallback.low / fallback.total) * 100,
        pct_med: (fallback.med / fallback.total) * 100,
        pct_high: (fallback.high / fallback.total) * 100,
        total: fallback.total,
        rvu_per_case: fallback.rvu / fallback.total,
        dollars_per_case: fallback.rvu_dollars / fallback.total,
      };
    }
    
    return { pct_low: 0, pct_med: 0, pct_high: 0, total: 0, rvu_per_case: 0, dollars_per_case: 0 };
  };

  // Overall stats
  const overallStats = useMemo(() => {
    if (!specialty) return null;
    
    return {
      totalCases: specialty.txn_count || 0,
      avgSeverity: specialty.avg_severity || 0,
      providerCount: specialty.provider_count || 0,
      coderCount: specialty.coder_count || 0,
      undercoded: specialty.undercoded_dollars || 0,
      undercodedCases: specialty.undercoded_cases || 0,
      overcoded: specialty.overcoded_dollars || 0,
      overcodedCases: specialty.overcoded_cases || 0,
    };
  }, [specialty]);

  if (!specialty) return null;

  return (
    <Modal show={show} onHide={onHide} size="lg" centered scrollable>
      <Modal.Header closeButton style={{ borderBottom: '2px solid var(--cmx-purple)' }}>
        <Modal.Title className="d-flex align-items-center gap-2" style={{ fontSize: '1rem' }}>
          <i className="bi bi-building" style={{ color: 'var(--cmx-purple)' }}></i>
          <span>{specialty.name || specialty.specialty}</span>
        </Modal.Title>
      </Modal.Header>
      
      <Modal.Body className="p-0">
        {/* Overall Stats Bar */}
        <div 
          className="d-flex align-items-center justify-content-center gap-4 py-2 border-bottom flex-wrap"
          style={{ backgroundColor: 'rgba(151, 61, 218, 0.04)', fontSize: '12px' }}
        >
          <span>
            <span className="fw-bold" style={{ color: 'var(--cmx-purple)' }}>
              {overallStats?.totalCases?.toLocaleString()}
            </span>
            <span className="text-muted ms-1">cases</span>
          </span>
          <span className="text-muted">|</span>
          <span>
            <span className="fw-bold">{overallStats?.avgSeverity?.toFixed(2)}</span>
            <span className="text-muted ms-1">avg E/M</span>
          </span>
          <span className="text-muted">|</span>
          <span>
            <span className="fw-bold">{overallStats?.providerCount}</span>
            <span className="text-muted ms-1">providers</span>
          </span>
          {overallStats?.undercoded > 0 && (
            <>
              <span className="text-muted">|</span>
              <span>
                <i className="bi bi-arrow-down-short" style={{ color: COLORS.undercoding }}></i>
                <span className="fw-bold" style={{ color: COLORS.undercoding }}>
                  ${overallStats.undercoded.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                </span>
                <span className="text-muted ms-1">undercoded</span>
              </span>
            </>
          )}
          {overallStats?.overcoded > 0 && (
            <>
              <span className="text-muted">|</span>
              <span>
                <i className="bi bi-arrow-up-short" style={{ color: COLORS.overcoding }}></i>
                <span className="fw-bold" style={{ color: COLORS.overcoding }}>
                  ${overallStats.overcoded.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                </span>
                <span className="text-muted ms-1">overcoded</span>
              </span>
            </>
          )}
        </div>

        {/* Legend + Info */}
        <div 
          className="d-flex flex-column align-items-center py-2 border-bottom"
          style={{ fontSize: '10px' }}
        >
          <div className="d-flex gap-4 mb-1">
            <div className="d-flex align-items-center gap-1">
              <div style={{ width: 10, height: 10, backgroundColor: COLORS.actual, opacity: COLORS.actualOpacity, borderRadius: 2 }} />
              <span className="text-muted">Actual</span>
            </div>
            <div className="d-flex align-items-center gap-1">
              <div style={{ width: 10, height: 10, backgroundColor: COLORS.benchmark, opacity: COLORS.benchmarkOpacity, borderRadius: 2 }} />
              <span className="text-muted">CMS Benchmark</span>
            </div>
          </div>
          <div className="text-muted fst-italic" style={{ fontSize: '9px' }}>
            Under/overcoding is calculated at provider level, then summed by category
          </div>
        </div>

        {/* Subcategories */}
        <div className="p-3" style={{ maxHeight: '65vh', overflowY: 'auto' }}>
          <div 
            style={{ 
              display: 'grid',
              gridTemplateColumns: 'repeat(auto-fill, minmax(320px, 1fr))',
              gap: '12px',
            }}
          >
            {subcategoryBreakdown.map(subcat => {
              const benchmark = getBenchmarkForSubcategory(specialty.name, subcat.subcategory);
              // Use provider-aggregated under/over values directly from subcategory
              const undercodedDollars = subcat.undercoded_dollars || 0;
              const overcodedDollars = subcat.overcoded_dollars || 0;
              const isUndercoded = undercodedDollars > 0;
              const isOvercoded = overcodedDollars > 0;
              
              return (
                <div 
                  key={subcat.subcategory}
                  className="border rounded p-2"
                  style={{ 
                    backgroundColor: isUndercoded 
                      ? 'rgba(5, 150, 105, 0.04)' 
                      : isOvercoded 
                        ? 'rgba(220, 38, 38, 0.04)' 
                        : '#fafafa',
                    borderColor: isUndercoded 
                      ? 'rgba(5, 150, 105, 0.2)' 
                      : isOvercoded 
                        ? 'rgba(220, 38, 38, 0.2)' 
                        : undefined,
                  }}
                >
                  {/* Subcategory Header */}
                  <div className="d-flex justify-content-between align-items-start mb-1">
                    <div>
                      <div className="fw-medium" style={{ fontSize: '12px' }}>
                        {subcat.subcategory}
                      </div>
                      <div className="text-muted" style={{ fontSize: '10px' }}>
                        {subcat.total.toLocaleString()} cases • Avg {subcat.avg_severity.toFixed(2)}
                      </div>
                    </div>
                    
                    {/* Under/Over Badge - from provider-level aggregation */}
                    <div className="text-end">
                      {isUndercoded && (
                        <div 
                          className="badge"
                          style={{ 
                            backgroundColor: 'rgba(5, 150, 105, 0.15)', 
                            color: COLORS.undercoding,
                            fontSize: '10px',
                          }}
                        >
                          <i className="bi bi-arrow-down-short"></i>
                          ${undercodedDollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </div>
                      )}
                      {isOvercoded && (
                        <div 
                          className="badge"
                          style={{ 
                            backgroundColor: 'rgba(220, 38, 38, 0.15)', 
                            color: COLORS.overcoding,
                            fontSize: '10px',
                          }}
                        >
                          <i className="bi bi-arrow-up-short"></i>
                          ${overcodedDollars.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                        </div>
                      )}
                      {!isUndercoded && !isOvercoded && (
                        <div 
                          className="badge bg-secondary-subtle text-muted"
                          style={{ fontSize: '10px' }}
                        >
                          On target
                        </div>
                      )}
                    </div>
                  </div>
                  
                  {/* Chart + Case Counts Side by Side */}
                  <div className="d-flex align-items-center gap-2">
                    {/* Chart */}
                    <SubcategoryChart
                      actualData={{ 
                        low: subcat.pct_low, 
                        med: subcat.pct_med, 
                        high: subcat.pct_high 
                      }}
                      benchmarkData={{ 
                        // buildBenchmarkLookup stores ratios (0-1); fallback may return 0-100
                        low: (benchmark.pct_low ?? 0) <= 1 ? (benchmark.pct_low ?? 0) * 100 : (benchmark.pct_low ?? 0), 
                        med: (benchmark.pct_med ?? 0) <= 1 ? (benchmark.pct_med ?? 0) * 100 : (benchmark.pct_med ?? 0), 
                        high: (benchmark.pct_high ?? 0) <= 1 ? (benchmark.pct_high ?? 0) * 100 : (benchmark.pct_high ?? 0) 
                      }}
                      width={180}
                      height={70}
                    />
                    
                    {/* Case Count Table */}
                    <div style={{ fontSize: '10px', flex: 1 }}>
                      <table className="w-100" style={{ borderCollapse: 'collapse' }}>
                        <thead>
                          <tr className="text-muted">
                            <th style={{ fontWeight: '500', padding: '2px 4px' }}></th>
                            <th style={{ fontWeight: '500', padding: '2px 4px', textAlign: 'right' }}>Cases</th>
                            <th style={{ fontWeight: '500', padding: '2px 4px', textAlign: 'right' }}>%</th>
                            <th style={{ fontWeight: '500', padding: '2px 4px', textAlign: 'right' }}>CMS</th>
                          </tr>
                        </thead>
                        <tbody>
                          <tr>
                            <td style={{ padding: '2px 4px', color: '#8fb996', fontWeight: '500' }}>Low</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.low.toLocaleString()}</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.pct_low.toFixed(0)}%</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{((benchmark.pct_low ?? 0) <= 1 ? (benchmark.pct_low ?? 0) * 100 : (benchmark.pct_low ?? 0)).toFixed(0)}%</td>
                          </tr>
                          <tr>
                            <td style={{ padding: '2px 4px', color: '#c9a227', fontWeight: '500' }}>Med</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.med.toLocaleString()}</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.pct_med.toFixed(0)}%</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{((benchmark.pct_med ?? 0) <= 1 ? (benchmark.pct_med ?? 0) * 100 : (benchmark.pct_med ?? 0)).toFixed(0)}%</td>
                          </tr>
                          <tr>
                            <td style={{ padding: '2px 4px', color: '#ff8787', fontWeight: '500' }}>High</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.high.toLocaleString()}</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.pct_high.toFixed(0)}%</td>
                            <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{((benchmark.pct_high ?? 0) <= 1 ? (benchmark.pct_high ?? 0) * 100 : (benchmark.pct_high ?? 0)).toFixed(0)}%</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
          
          {subcategoryBreakdown.length === 0 && (
            <div className="text-center text-muted py-4">
              No subcategory data available for this specialty
            </div>
          )}
        </div>
      </Modal.Body>
    </Modal>
  );
};

export default EMSpecialtyDetailModal;
