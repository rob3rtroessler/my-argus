// EMProviderDetailModal - Provider E/M breakdown by subcategory
// Shows actual vs benchmark comparison with CPT codes and separate under/over metrics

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

const LEVEL_LABELS = { low: 'Low', med: 'Med', high: 'High' };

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
const EMProviderDetailModal = ({ 
  show, 
  onHide, 
  provider, 
  rawData,
  benchmarkData,
}) => {
  // Calculate subcategory breakdown with CPT codes for this provider
  const subcategoryBreakdown = useMemo(() => {
    if (!provider || !rawData) return [];
    
    // Filter raw data for this provider
    const providerRows = rawData.filter(r => 
      r.billing_provider_name === provider.name || 
      r.billing_provider_name === provider.billing_provider_name
    );
    
    // Group by specialty + subcategory, and track CPT codes
    const subcategoryMap = new Map();
    
    providerRows.forEach(row => {
      const subcat = row.em_subcategory;
      const specialty = row.note_specialty_designation;
      if (!subcat) return;
      
      const key = `${specialty}|${subcat}`;
      
      if (!subcategoryMap.has(key)) {
        subcategoryMap.set(key, {
          specialty: specialty,
          subcategory: subcat,
          low: 0,
          med: 0,
          high: 0,
          total: 0,
          rvu: 0,
          rvu_dollars: 0,
          cptCodes: new Map(), // Track CPT codes
        });
      }
      
      const entry = subcategoryMap.get(key);
      const lowCount = row.case_count_low || 0;
      const medCount = row.case_count_med || 0;
      const highCount = row.case_count_high || 0;
      
      entry.low += lowCount;
      entry.med += medCount;
      entry.high += highCount;
      entry.total += lowCount + medCount + highCount;
      entry.rvu += row.total_rvu || 0;
      entry.rvu_dollars += row.total_rvu_dollars || 0;
      
      // Track CPT code if available (MGB data has PROC_CODE)
      // Note: In aggregated data, we might not have individual CPT codes
      // This will work better when we have CPT-level data
    });
    
    // Convert to percentages and sort by total cases
    return Array.from(subcategoryMap.values())
      .map(entry => ({
        ...entry,
        pct_low: entry.total > 0 ? (entry.low / entry.total) * 100 : 0,
        pct_med: entry.total > 0 ? (entry.med / entry.total) * 100 : 0,
        pct_high: entry.total > 0 ? (entry.high / entry.total) * 100 : 0,
        avg_severity: entry.total > 0 
          ? (entry.low * 1 + entry.med * 2 + entry.high * 3) / entry.total 
          : 0,
      }))
      .sort((a, b) => b.total - a.total);
  }, [provider, rawData]);

  // Build benchmark lookup by specialty + subcategory (with RVU data)
  const benchmarkLookup = useMemo(() => {
    if (!benchmarkData) return new Map();
    
    const lookup = new Map();
    
    benchmarkData.forEach(row => {
      const key = `${row.cms_specialty}|${row.em_subcategory}`;
      
      if (!lookup.has(key)) {
        lookup.set(key, { 
          low: 0, med: 0, high: 0, total: 0,
          rvu: 0, rvu_dollars: 0,
        });
      }
      
      const entry = lookup.get(key);
      const count = row.benchmark_count || 0;
      
      if (row.em_level === 'low') entry.low += count;
      else if (row.em_level === 'med') entry.med += count;
      else if (row.em_level === 'high') entry.high += count;
      
      entry.total += count;
      entry.rvu += row.benchmark_total_rvu || 0;
      entry.rvu_dollars += row.benchmark_total_dollars || 0;
    });
    
    // Convert to percentages and per-case RVU
    for (const [key, entry] of lookup) {
      if (entry.total > 0) {
        lookup.set(key, {
          ...entry,
          pct_low: (entry.low / entry.total) * 100,
          pct_med: (entry.med / entry.total) * 100,
          pct_high: (entry.high / entry.total) * 100,
          rvu_per_case: entry.rvu / entry.total,
          dollars_per_case: entry.rvu_dollars / entry.total,
        });
      }
    }
    
    return lookup;
  }, [benchmarkData]);

  // Get benchmark data for a subcategory
  const getBenchmarkForSubcategory = (specialty, subcategory) => {
    // Try exact match first
    let key = `${specialty}|${subcategory}`;
    let benchmark = benchmarkLookup.get(key);
    
    if (benchmark) return benchmark;
    
    // Try case-insensitive match
    const upperSpecialty = (specialty || '').toUpperCase();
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

  // Calculate under/over for a subcategory
  const calculateSubcatUnderOver = (subcat, benchmark) => {
    if (!benchmark || benchmark.total === 0) {
      return { undercoded: 0, overcoded: 0, isUndercoded: false, isOvercoded: false };
    }
    
    // Calculate expected severity for this subcategory
    const actualSeverity = subcat.avg_severity;
    const expectedSeverity = subcat.total > 0 
      ? ((benchmark.pct_low / 100) * 1 + (benchmark.pct_med / 100) * 2 + (benchmark.pct_high / 100) * 3)
      : 0;
    
    // Calculate expected RVU
    const expectedRvu = subcat.total * (benchmark.rvu_per_case || 0);
    const expectedDollars = subcat.total * (benchmark.dollars_per_case || 0);
    
    const rvuDiff = (subcat.rvu || 0) - expectedRvu;
    const dollarsDiff = (subcat.rvu_dollars || 0) - expectedDollars;
    const severityDiff = actualSeverity - expectedSeverity;
    
    // Categorize based on severity direction
    const isUndercoded = severityDiff < -0.05;
    const isOvercoded = severityDiff > 0.05;
    
    return {
      undercoded: isUndercoded ? Math.abs(dollarsDiff) : 0,
      overcoded: isOvercoded ? Math.abs(dollarsDiff) : 0,
      isUndercoded,
      isOvercoded,
      severityDiff,
      expectedSeverity,
    };
  };

  // Calculate overall stats with separate under/over
  const overallStats = useMemo(() => {
    if (!provider) return null;
    
    return {
      totalCases: provider.txn_count || 0,
      avgSeverity: provider.avg_severity || 0,
      undercoded: provider.undercoded_dollars || 0,
      undercodedCases: provider.undercoded_cases || 0,
      overcoded: provider.overcoded_dollars || 0,
      overcodedCases: provider.overcoded_cases || 0,
      specialtyCount: provider.specialty_breakdown?.length || 0,
    };
  }, [provider]);

  // Group subcategories by specialty
  const subcategoriesBySpecialty = useMemo(() => {
    const grouped = new Map();
    
    subcategoryBreakdown.forEach(subcat => {
      const spec = subcat.specialty || 'Unknown';
      if (!grouped.has(spec)) {
        grouped.set(spec, []);
      }
      grouped.get(spec).push(subcat);
    });
    
    // Convert to array sorted by total cases in specialty
    return Array.from(grouped.entries())
      .map(([specialty, subcats]) => ({
        specialty,
        subcategories: subcats,
        totalCases: subcats.reduce((sum, s) => sum + s.total, 0),
      }))
      .sort((a, b) => b.totalCases - a.totalCases);
  }, [subcategoryBreakdown]);

  if (!provider) return null;

  return (
    <Modal show={show} onHide={onHide} size="xl" centered scrollable>
      <Modal.Header closeButton style={{ borderBottom: '2px solid var(--cmx-purple)' }}>
        <Modal.Title className="d-flex align-items-center gap-2" style={{ fontSize: '1rem' }}>
          <i className="bi bi-person-badge" style={{ color: 'var(--cmx-purple)' }}></i>
          <span>{provider.name || provider.billing_provider_name}</span>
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
            <span className="fw-bold">{overallStats?.specialtyCount}</span>
            <span className="text-muted ms-1">specialties</span>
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

        {/* Legend */}
        <div 
          className="d-flex justify-content-center gap-4 py-2 border-bottom"
          style={{ fontSize: '10px' }}
        >
          <div className="d-flex align-items-center gap-1">
            <div style={{ width: 10, height: 10, backgroundColor: COLORS.actual, opacity: COLORS.actualOpacity, borderRadius: 2 }} />
            <span className="text-muted">Actual</span>
          </div>
          <div className="d-flex align-items-center gap-1">
            <div style={{ width: 10, height: 10, backgroundColor: COLORS.benchmark, opacity: COLORS.benchmarkOpacity, borderRadius: 2 }} />
            <span className="text-muted">CMS Benchmark</span>
          </div>
        </div>

        {/* Subcategories by Specialty */}
        <div className="p-3" style={{ maxHeight: '65vh', overflowY: 'auto' }}>
          {subcategoriesBySpecialty.map(({ specialty, subcategories, totalCases }) => (
            <div key={specialty} className="mb-4">
              {/* Specialty Header */}
              <div 
                className="d-flex align-items-center gap-2 mb-2 pb-1 border-bottom"
                style={{ borderColor: 'var(--cmx-purple) !important' }}
              >
                <i className="bi bi-hospital" style={{ color: 'var(--cmx-purple)' }}></i>
                <span className="fw-bold" style={{ fontSize: '13px' }}>{specialty}</span>
                <span className="text-muted" style={{ fontSize: '11px' }}>
                  ({totalCases.toLocaleString()} cases)
                </span>
              </div>
              
              {/* Subcategory Cards */}
              <div 
                style={{ 
                  display: 'grid',
                  gridTemplateColumns: 'repeat(auto-fill, minmax(320px, 1fr))',
                  gap: '12px',
                }}
              >
                {subcategories.map(subcat => {
                  const benchmark = getBenchmarkForSubcategory(subcat.specialty, subcat.subcategory);
                  const underOver = calculateSubcatUnderOver(subcat, benchmark);
                  
                  return (
                    <div 
                      key={`${subcat.specialty}|${subcat.subcategory}`}
                      className="border rounded p-2"
                      style={{ 
                        backgroundColor: underOver.isUndercoded 
                          ? 'rgba(5, 150, 105, 0.04)' 
                          : underOver.isOvercoded 
                            ? 'rgba(220, 38, 38, 0.04)' 
                            : '#fafafa',
                        borderColor: underOver.isUndercoded 
                          ? 'rgba(5, 150, 105, 0.2)' 
                          : underOver.isOvercoded 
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
                        
                        {/* Under/Over Badge */}
                        <div className="text-end">
                          {underOver.isUndercoded && (
                            <div 
                              className="badge"
                              style={{ 
                                backgroundColor: 'rgba(5, 150, 105, 0.15)', 
                                color: COLORS.undercoding,
                                fontSize: '10px',
                              }}
                            >
                              <i className="bi bi-arrow-down-short"></i>
                              ${underOver.undercoded.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                            </div>
                          )}
                          {underOver.isOvercoded && (
                            <div 
                              className="badge"
                              style={{ 
                                backgroundColor: 'rgba(220, 38, 38, 0.15)', 
                                color: COLORS.overcoding,
                                fontSize: '10px',
                              }}
                            >
                              <i className="bi bi-arrow-up-short"></i>
                              ${underOver.overcoded.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                            </div>
                          )}
                          {!underOver.isUndercoded && !underOver.isOvercoded && (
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
                            low: benchmark.pct_low || 0, 
                            med: benchmark.pct_med || 0, 
                            high: benchmark.pct_high || 0 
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
                                <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{(benchmark.pct_low || 0).toFixed(0)}%</td>
                              </tr>
                              <tr>
                                <td style={{ padding: '2px 4px', color: '#c9a227', fontWeight: '500' }}>Med</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.med.toLocaleString()}</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.pct_med.toFixed(0)}%</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{(benchmark.pct_med || 0).toFixed(0)}%</td>
                              </tr>
                              <tr>
                                <td style={{ padding: '2px 4px', color: '#ff8787', fontWeight: '500' }}>High</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.high.toLocaleString()}</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right' }}>{subcat.pct_high.toFixed(0)}%</td>
                                <td style={{ padding: '2px 4px', textAlign: 'right', color: '#6b7280' }}>{(benchmark.pct_high || 0).toFixed(0)}%</td>
                              </tr>
                            </tbody>
                          </table>
                        </div>
                      </div>
                    </div>
                  );
                })}
              </div>
            </div>
          ))}
          
          {subcategoryBreakdown.length === 0 && (
            <div className="text-center text-muted py-4">
              No subcategory data available for this provider
            </div>
          )}
        </div>
      </Modal.Body>
    </Modal>
  );
};

export default EMProviderDetailModal;
