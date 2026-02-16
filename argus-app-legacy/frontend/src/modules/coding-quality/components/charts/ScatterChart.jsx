import React, { useEffect, useRef, useMemo, useState } from 'react';
import * as d3 from 'd3';
import clsx from 'clsx';

const INFO_BAR_HEIGHT = 32;

// Stable jitter function (hash-based, consistent per ID) - defined outside component
const stableJitter = (id, seed = 0) => {
  let hash = 0;
  const str = String(id) + seed;
  for (let i = 0; i < str.length; i++) {
    hash = ((hash << 5) - hash) + str.charCodeAt(i);
    hash |= 0;
  }
  return ((hash % 100) / 100 - 0.5) * 10; // Range: -5 to +5
};

/**
 * D3 Scatterplot for Coding Quality Cases
 * 
 * Props:
 * - data: Array of case objects
 * - xField: Field for X axis
 * - yField: Field for Y axis
 * - colorField: Field for coloring dots (optional)
 * - onHover: Callback(case)
 */
const ScatterChart = ({ 
  data = [], 
  xField = 'total_new_score',
  yField = 'total_orig_score',
  colorField = 'overall_final_category', // New prop
  sizeField = 'fixed', // New prop
  aggregation = { enabled: false }, // New prop
  selectedCases = null, // Array of selected case objects
  onBrush, // Callback for brush selection
  className 
}) => {
  const svgRef = useRef(null);
  const wrapperRef = useRef(null);
  const legendTooltipRef = useRef(null);
  
  // State for hover info (displayed in bottom info bar)
  const [hoverInfo, setHoverInfo] = useState(null);

  // Helper to get nested value from object (e.g., "metrics.detail.icd.precision")
  const getNestedValue = (obj, path) => {
    if (!path || !obj) return undefined;
    return path.split('.').reduce((o, k) => (o || {})[k], obj);
  };

  // Helper to look up labels
  const getLabel = (field) => {
    const labels = {
      'total_new_score': 'Total Score',
      'icd_new_score': 'ICD Score',
      'cpt_new_score': 'CPT Score',
      'overall_final_category': 'Severity',
      'icd_final_category': 'ICD Severity',
      'cpt_final_category': 'CPT Severity',
      'health_system': 'Health System',
      'service_line': 'Service Line',
      'gender': 'Gender',
      'new_acceptability': 'Acceptability',
      'metrics.detail.icd.precision': 'ICD Precision',
      'metrics.detail.icd.recall': 'ICD Recall',
      'metrics.detail.icd.f1': 'ICD F1',
      'metrics.detail.cpt.precision': 'CPT Precision',
      'metrics.detail.cpt.recall': 'CPT Recall',
      'metrics.detail.cpt.f1': 'CPT F1',
      'metrics.fp': 'False Positives',
      'metrics.fn': 'False Negatives',
    };
    return labels[field] || field.split('.').pop().replace(/_/g, ' ');
  };

  // Helper to get field value (handles nested paths)
  const getFieldValue = (d, field) => {
    if (!field) return undefined;
    if (field.includes('.')) {
      return getNestedValue(d, field);
    }
    return d[field];
  };

  // Semantic legend for severity (matches slicer style)
  const SEVERITY_LEGEND = [
    { key: '0_IDEAL', label: 'Ideal', color: '#28a745' },
    { key: '1_LOW', label: 'Low', color: '#17a2b8' },
    { key: '2_MEDIUM', label: 'Medium', color: '#ffc107' },
    { key: '3_HIGH', label: 'High', color: '#fd7e14' },
    { key: '5_CRITICAL', label: 'Critical', color: '#dc3545' }
  ];

  // Get unique color values from data
  const colorValues = useMemo(() => {
    if (!data || data.length === 0) return [];
    return Array.from(new Set(data.map(d => d[colorField]))).filter(Boolean).sort();
  }, [data, colorField]);

  // Color Scale (Tableau10 + Semantic)
  const colorScale = useMemo(() => {
    const scale = d3.scaleOrdinal(d3.schemeTableau10);
    // Override for specific semantic fields
    if (colorField === 'overall_final_category') {
        return (val) => {
            const map = {
                '0_IDEAL': '#28a745',
                '1_LOW': '#17a2b8',
                '2_MEDIUM': '#ffc107',
                '3_HIGH': '#fd7e14',
                '5_CRITICAL': '#dc3545'
            };
            return map[val] || '#999';
        };
    }
    return scale;
  }, [colorField]);

  // Initialize chart once
  useEffect(() => {
    if (!wrapperRef.current) return;
    const container = d3.select(svgRef.current);
    const width = wrapperRef.current.clientWidth || 600;
    const height = wrapperRef.current.clientHeight || 400;
    const margin = { top: 10, right: 20, bottom: 55, left: 50 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    // Setup SVG structure if not exists
    if (container.select('g.chart-area').empty()) {
      const svg = container
        .attr('width', width)
        .attr('height', height)
        .append('g')
        .attr('class', 'chart-area')
        .attr('transform', `translate(${margin.left},${margin.top})`);

      svg.append('g').attr('class', 'grid-x').attr('transform', `translate(0,${chartHeight})`).attr('opacity', 0.1);
      svg.append('g').attr('class', 'grid-y').attr('opacity', 0.1);
      svg.append('g').attr('class', 'axis-x').attr('transform', `translate(0,${chartHeight})`);
      svg.append('g').attr('class', 'axis-y');
      svg.append('g').attr('class', 'dots-area');
      
      // Axis Labels - matching legend style
      svg.append('text').attr('class', 'label-x')
        .attr('x', chartWidth / 2).attr('y', chartHeight + 32)
        .attr('fill', '#495057').attr('text-anchor', 'middle')
        .style('font-size', '0.6rem').style('font-weight', '600')
        .style('text-transform', 'uppercase').style('letter-spacing', '0.5px');
      
      svg.append('text').attr('class', 'label-y')
        .attr('transform', 'rotate(-90)').attr('x', -chartHeight / 2).attr('y', -32)
        .attr('fill', '#495057').attr('text-anchor', 'middle')
        .style('font-size', '0.6rem').style('font-weight', '600')
        .style('text-transform', 'uppercase').style('letter-spacing', '0.5px');
    }
  }, []); // Run once on mount

  // Update Chart on Data/Prop Change
  useEffect(() => {
    if (!data || !wrapperRef.current) return;

    const width = wrapperRef.current.clientWidth || 600;
    const height = wrapperRef.current.clientHeight || 400;
    const margin = { top: 10, right: 20, bottom: 55, left: 50 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    const svg = d3.select(svgRef.current).select('g.chart-area');
    const t = svg.transition().duration(200).ease(d3.easeCubicOut);

    // Helper to get value (handles nested paths like "metrics.detail.icd.precision")
    const getValue = (d, field) => {
      if (!field) return undefined;
      if (field.includes('.')) {
        return field.split('.').reduce((o, k) => (o || {})[k], d);
      }
      return d[field];
    };

    // 0. Aggregation Logic - aggregate by EXACT X and Y values
    let displayData = data;
    if (aggregation.enabled) {
       const keyFields = aggregation.keyFields || [xField, yField];
       
       // Create composite key from exact values
       const getCompositeKey = (d) => keyFields.map(f => {
         const val = getValue(d, f);
         return val !== undefined && val !== null ? String(val) : 'Unknown';
       }).join('|');
       
       const groups = d3.rollup(
         data,
         v => {
           const first = v[0];
           return {
             case_id: `agg-${getCompositeKey(first)}`,
             _xValue: getValue(first, xField),
             _yValue: getValue(first, yField),
             _colorValue: getValue(first, colorField),
           count: v.length,
             _cases: v
           };
         },
         d => getCompositeKey(d)
       );
       
       displayData = Array.from(groups.values());
    }

    // 1. Determine Data Types & Scales
    const isCategorical = (field) => {
      const sample = displayData.find(d => {
        const val = aggregation.enabled ? d._xValue : getValue(d, field);
        return val != null;
      });
      if (!sample) return false;
      const val = aggregation.enabled 
        ? (field === xField ? sample._xValue : field === yField ? sample._yValue : getValue(sample, field))
        : getValue(sample, field);
      return typeof val === 'string';
    };

    const xIsCat = isCategorical(xField);
    const yIsCat = isCategorical(yField);

    // Helper to get X/Y value from displayData item
    const getXVal = (d) => aggregation.enabled ? d._xValue : getValue(d, xField);
    const getYVal = (d) => aggregation.enabled ? d._yValue : getValue(d, yField);
    const getColorVal = (d) => aggregation.enabled ? d._colorValue : getValue(d, colorField);

    // X Scale - use actual data range with ±0.5 padding for full circle visibility
    let xScale;
    if (xIsCat) {
      const domain = Array.from(new Set(displayData.map(d => getXVal(d) || 'Unknown'))).sort();
      xScale = d3.scalePoint().domain(domain).range([0, chartWidth]).padding(0.5);
    } else {
      const xMin = d3.min(displayData, d => +getXVal(d) || 0);
      const xMax = d3.max(displayData, d => +getXVal(d) || 0);
      // Add ±0.5 padding so circles at edges are fully visible
      xScale = d3.scaleLinear().domain([xMin - 0.5, xMax + 0.5]).range([0, chartWidth]);
    }

    // Y Scale - use actual data range with ±0.5 padding for full circle visibility
    let yScale;
    if (yIsCat) {
      const domain = Array.from(new Set(displayData.map(d => getYVal(d) || 'Unknown'))).sort();
      yScale = d3.scalePoint().domain(domain).range([chartHeight, 0]).padding(0.5);
    } else {
      const yMin = d3.min(displayData, d => +getYVal(d) || 0);
      const yMax = d3.max(displayData, d => +getYVal(d) || 0);
      // Add ±0.5 padding so circles at edges are fully visible
      yScale = d3.scaleLinear().domain([yMin - 0.5, yMax + 0.5]).range([chartHeight, 0]);
    }

    // Size Scale - min radius 2.5px
    let sizeScale = () => 2.5; // Default fixed at 2.5px
    if (sizeField !== 'fixed' && sizeField !== 'count') {
        const getSizeVal = (d) => {
          const val = getValue(d, sizeField);
          return +val || 0;
        };
        const sizeExtent = d3.extent(displayData, getSizeVal);
        sizeScale = d3.scaleSqrt().domain(sizeExtent).range([2.5, 10]);
    } else if (sizeField === 'count' || aggregation.enabled) {
        // Size by count if aggregated
        const sizeExtent = d3.extent(displayData, d => d.count || 1);
        sizeScale = d3.scaleSqrt().domain(sizeExtent).range([2.5, 12]);
    }

    // Helper for positioning (stable jitter based on case_id - deterministic hash)
    const getX = (d) => {
      const rawVal = getXVal(d);
      const val = xIsCat ? (rawVal || 'Unknown') : (+rawVal || 0);
      let pos = xScale(val);
      if (xIsCat) pos += stableJitter(d.case_id, 'x');
      return pos;
    };

    const getY = (d) => {
      const rawVal = getYVal(d);
      const val = yIsCat ? (rawVal || 'Unknown') : (+rawVal || 0);
      let pos = yScale(val);
      if (yIsCat) pos += stableJitter(d.case_id, 'y');
      return pos;
    };

    // 2. Axes Updates
    const xAxisCall = d3.axisBottom(xScale).ticks(xIsCat ? null : 8);
    const yAxisCall = d3.axisLeft(yScale).ticks(yIsCat ? null : 5);

    svg.select('.axis-x').transition(t).call(xAxisCall);
    svg.select('.axis-y').transition(t).call(yAxisCall);
    
    // Gridlines
    if (!xIsCat) {
       svg.select('.grid-x').transition(t).call(d3.axisBottom(xScale).tickSize(-chartHeight).tickFormat('')).attr('opacity', 0.1);
    } else {
       svg.select('.grid-x').attr('opacity', 0);
    }

    // Hide horizontal grid lines
    svg.select('.grid-y').attr('opacity', 0);
    
    // Labels (Using helper for proper text) - update position dynamically
    svg.select('.label-x')
      .attr('x', chartWidth / 2)
      .attr('y', chartHeight + 45)
      .text(getLabel(xField));
    svg.select('.label-y')
      .attr('x', -chartHeight / 2)
      .text(getLabel(yField));

    // Build selection set once for efficiency
    const selectedIds = selectedCases && selectedCases.length > 0 
      ? new Set(selectedCases.map(c => c.case_id)) 
      : null;

    // Helper to check if a dot is selected (handles aggregation)
    const isSelected = (d) => {
      if (!selectedIds) return false;
      // For aggregated dots, check if ANY underlying case is selected
      if (d._cases && d._cases.length > 0) {
        return d._cases.some(c => selectedIds.has(c.case_id));
      }
      return selectedIds.has(d.case_id);
    };

    // Helper for selection-aware opacity
    const getOpacity = (d) => {
      if (!selectedIds) return 0.7;
      return isSelected(d) ? 0.9 : 0.3;
    };

    // Helper to get size value
    const getSizeValue = (d) => {
      if (sizeField === 'count') return d.count || 1;
      if (sizeField === 'fixed') return 0;
      return getValue(d, sizeField) || 0;
    };

    // 3. Dots Update
    svg.select('.dots-area')
      .selectAll('circle')
      .data(displayData, d => d.case_id) 
      .join(
        enter => enter.append('circle')
          .attr('cx', d => getX(d))
          .attr('cy', d => getY(d))
          .attr('r', 0)
          .attr('fill', d => colorScale(getColorVal(d) || 'Unknown'))
          .attr('opacity', 0)
          .call(enter => enter.transition(t)
            .attr('r', d => sizeScale(getSizeValue(d)))),
        
        update => update.call(update => update.transition(t)
          .attr('cx', d => getX(d))
          .attr('cy', d => getY(d))
          .attr('r', d => sizeScale(getSizeValue(d)))
          .attr('fill', d => colorScale(getColorVal(d) || 'Unknown'))),
        
        exit => exit.call(exit => exit.transition(t).attr('r', 0).remove())
      )
      // Apply selection styling AFTER join (not affected by transitions)
      .attr('stroke', d => isSelected(d) ? '#973DDA' : 'white')
      .attr('stroke-width', d => isSelected(d) ? 2.5 : 1)
      .attr('opacity', d => getOpacity(d))
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        // Highlight this circle with purple stroke
        d3.select(this).attr('opacity', 1).attr('stroke', '#973DDA').attr('stroke-width', 2.5);
        
        // Dim all other circles
        svg.select('.dots-area').selectAll('circle')
          .filter(other => other.case_id !== d.case_id)
          .attr('opacity', 0.2);
        
        // Set hover info for bottom bar
        setHoverInfo({
          caseId: d.case_id,
          xValue: getXVal(d),
          yValue: getYVal(d),
          colorValue: getColorVal(d),
          count: d.count || 1
        });
      })
      .on('mouseleave', function(event, d) {
        // Restore selection state on mouseleave
        const dotSelected = isSelected(d);
        d3.select(this)
          .attr('stroke', dotSelected ? '#973DDA' : 'white')
          .attr('stroke-width', dotSelected ? 2.5 : 1)
          .attr('opacity', getOpacity(d));
        
        // Restore all circles to their proper opacity
        svg.select('.dots-area').selectAll('circle')
          .attr('opacity', dd => getOpacity(dd));
        
        // Clear hover info
        setHoverInfo(null);
      })
      .on('click', function(event, d) {
        event.stopPropagation();
        // Toggle selection of this individual circle
        const cases = d._cases ? d._cases : [d]; // Handle aggregated vs individual
        if (onBrush) {
          if (isSelected(d)) {
            // Deselect - remove these cases from selection
            const casesToRemove = new Set(cases.map(c => c.case_id));
            const newSelection = (selectedCases || []).filter(c => !casesToRemove.has(c.case_id));
            onBrush(newSelection);
          } else {
            // Add to selection
            const existingIds = new Set((selectedCases || []).map(c => c.case_id));
            const newCases = cases.filter(c => !existingIds.has(c.case_id));
            onBrush([...(selectedCases || []), ...newCases]);
          }
        }
      });

    // 5. Brush Logic
    const brush = d3.brush()
      .extent([[0, 0], [chartWidth, chartHeight]])
      .on('end', (event) => {
        if (!event.sourceEvent) return;
        
        if (!event.selection) {
          onBrush && onBrush([]);
          return;
        }

        const [[x0, y0], [x1, y1]] = event.selection;
        
        // Find selected points
        const selectedData = displayData.filter(d => {
          const cx = getX(d);
          const cy = getY(d);
          return cx >= x0 && cx <= x1 && cy >= y0 && cy <= y1;
        });

        // If aggregated, flatten to get all underlying cases
        const selectedCases = aggregation.enabled 
          ? selectedData.flatMap(d => d._cases)
          : selectedData;

        onBrush && onBrush(selectedCases);
      });

    // Append or select brush group (use 'brush' class for consistent styling)
    let brushGroup = svg.select('.brush');
    if (brushGroup.empty()) {
      brushGroup = svg.append('g').attr('class', 'brush');
    }
    brushGroup.call(brush);
    
    // IMPORTANT: Raise dots ABOVE brush so hover/click events work on circles
    // The brush overlay still captures drag events for brushing
    svg.select('.dots-area').raise();

  }, [data, xField, yField, colorField, sizeField, aggregation, selectedCases, onBrush, colorScale, setHoverInfo]); 

  // Check if using severity field for semantic legend
  const useSeverityLegend = colorField === 'overall_final_category';

  return (
    <div className={clsx('w-100 h-100 d-flex flex-column', className)}>
      {/* Compact Legend Bar */}
      {colorValues.length > 0 && (
        <div style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          gap: '6px',
          padding: '4px 8px',
          borderBottom: '1px solid var(--line, #e9ecef)',
          background: 'rgba(254, 110, 78, 0.05)',
          flexShrink: 0,
          minHeight: '24px',
        }}>
          <span style={{ fontSize: '0.55rem', color: '#6c757d', textTransform: 'uppercase', letterSpacing: '0.3px', whiteSpace: 'nowrap' }}>
            Colored by <span style={{ fontWeight: 600, color: '#495057' }}>{getLabel(colorField)}</span>:
          </span>
          {useSeverityLegend ? (
            // Semantic severity legend - compact
            SEVERITY_LEGEND.filter(item => colorValues.includes(item.key)).map(item => (
              <div
                key={item.key}
                style={{
                  display: 'flex',
                  alignItems: 'center',
                  gap: '3px',
                  padding: '2px 5px',
                  borderRadius: '3px',
                  background: '#fff',
                  border: '1px solid #e9ecef',
                  cursor: 'default'
                }}
                title={item.label}
              >
                <span style={{
                  width: '8px',
                  height: '8px',
                  borderRadius: '2px',
                  background: item.color,
                  flexShrink: 0
                }} />
                <span style={{ fontSize: '9px', fontWeight: 500, color: '#495057' }}>{item.label}</span>
              </div>
            ))
          ) : (
            // Generic color legend - compact
            colorValues.map(val => (
              <div
                key={val}
                style={{
                  display: 'flex',
                  alignItems: 'center',
                  gap: '3px',
                  padding: '2px 5px',
                  borderRadius: '3px',
                  background: '#fff',
                  border: '1px solid #e9ecef',
                  cursor: 'default'
                }}
                title={String(val)}
              >
                <span style={{
                  width: '8px',
                  height: '8px',
                  borderRadius: '2px',
                  background: colorScale(val),
                  flexShrink: 0
                }} />
                <span style={{ fontSize: '9px', color: '#495057' }}>
                  {String(val).length > 8 ? String(val).slice(0, 6) + '…' : val}
                </span>
              </div>
            ))
          )}
        </div>
      )}

      {/* Chart Area */}
      <div ref={wrapperRef} className="flex-grow-1 position-relative" style={{ minHeight: 0 }}>
      <svg ref={svgRef} style={{ overflow: 'visible', width: '100%', height: '100%' }}></svg>

      {(!data || data.length === 0) && (
        <div className="position-absolute top-50 start-50 translate-middle text-muted">
          No data available
        </div>
      )}
      </div>

      {/* Info Bar (fixed at bottom, like slicer) */}
      <div style={{
        height: `${INFO_BAR_HEIGHT}px`,
        borderTop: '1px solid #e9ecef',
        background: '#f8f9fa',
        display: 'flex',
        alignItems: 'center',
        padding: '0 12px',
        fontSize: '11px',
        color: '#495057',
        flexShrink: 0,
        gap: '8px'
      }}>
        {hoverInfo ? (
          <>
            {/* Severity badge */}
            {useSeverityLegend && (() => {
              const severityItem = SEVERITY_LEGEND.find(l => l.key === hoverInfo.colorValue);
              return severityItem ? (
                <span style={{
                  display: 'inline-flex',
                  alignItems: 'center',
                  padding: '2px 6px',
                  borderRadius: '3px',
                  background: severityItem.color,
                  color: severityItem.key === '2_MEDIUM' ? '#212529' : '#fff',
                  fontSize: '10px',
                  fontWeight: 700,
                  letterSpacing: '0.5px',
                  flexShrink: 0
                }}>
                  {severityItem.label}
                </span>
              ) : null;
            })()}
            
            {/* Case ID */}
            <span style={{ fontWeight: 500, color: '#212529' }}>{hoverInfo.caseId}</span>
            
            <span style={{ color: '#adb5bd' }}>|</span>
            
            {/* X Value */}
            <span style={{ color: '#6c757d' }}>
              {getLabel(xField)}: <strong style={{ color: '#212529' }}>{typeof hoverInfo.xValue === 'number' ? hoverInfo.xValue.toFixed(2) : hoverInfo.xValue}</strong>
            </span>
            
            {/* Y Value */}
            <span style={{ color: '#6c757d' }}>
              {getLabel(yField)}: <strong style={{ color: '#212529' }}>{typeof hoverInfo.yValue === 'number' ? hoverInfo.yValue.toFixed(2) : hoverInfo.yValue}</strong>
            </span>
            
            {/* Count if aggregated */}
            {hoverInfo.count > 1 && (
              <span style={{ marginLeft: 'auto', color: '#6c757d', flexShrink: 0 }}>
                <strong style={{ color: '#212529' }}>{hoverInfo.count}</strong> <span style={{ fontSize: '10px' }}>cases</span>
              </span>
            )}
          </>
        ) : (
          <span style={{ color: '#adb5bd', fontStyle: 'italic' }}>
            {selectedCases && selectedCases.length > 0 
              ? <><strong style={{ color: '#6c757d' }}>{selectedCases.length}</strong> case{selectedCases.length > 1 ? 's' : ''} selected</>
              : 'Hover over a point for details, brush to select, or click to toggle'}
          </span>
        )}
      </div>

      {/* Legend Tooltip (fixed position) */}
      <div
        ref={legendTooltipRef}
        style={{
          position: 'fixed',
          background: '#333',
          color: '#fff',
          padding: '4px 8px',
          borderRadius: '4px',
          fontSize: '11px',
          opacity: 0,
          pointerEvents: 'none',
          transition: 'opacity 0.15s',
          transform: 'translateX(-50%)',
          zIndex: 1000,
          whiteSpace: 'nowrap'
        }}
      />
    </div>
  );
};

export default ScatterChart;

