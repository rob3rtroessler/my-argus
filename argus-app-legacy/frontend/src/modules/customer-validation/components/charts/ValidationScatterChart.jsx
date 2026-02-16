// ValidationScatterChart - D3 scatter plot for customer validation
// SPECIAL FEATURES:
// - Grouped by Service Line with HORIZONTAL dashed separators
// - Service line labels on RIGHT side of Y-axis, at TOP of each segment
// - Subtle background shading per service line zone (CMX colors)
// - Full customization: X-axis (score), Y-axis (category), Color, Size, Aggregation

import React, { useEffect, useRef, useMemo, useState } from 'react';
import * as d3 from 'd3';
import clsx from 'clsx';

const INFO_BAR_HEIGHT = 32;

// Stable jitter function
const stableJitter = (id, seed = 0) => {
  let hash = 0;
  const str = String(id) + seed;
  for (let i = 0; i < str.length; i++) {
    hash = ((hash << 5) - hash) + str.charCodeAt(i);
    hash |= 0;
  }
  return ((hash % 100) / 100 - 0.5) * 8;
};

// Severity color mapping
const SEVERITY_COLORS = {
  '0_IDEAL': '#28a745',
  '1_LOW': '#17a2b8',
  '2_MEDIUM': '#ffc107',
  '3_HIGH': '#fd7e14',
  '5_CRITICAL': '#dc3545',
  'Unknown': '#999'
};

// CMX Brand Colors for Service Lines
const SERVICE_LINE_COLORS = {
  'Radiology': '#973DDA',   // CMX Purple
  'RAD': '#973DDA',
  'Surgery': '#FE6E4E',     // CMX Coral
  'SURG': '#FE6E4E',
  'Pathology': '#CFC17F',   // CMX Gold
  'PATH': '#CFC17F',
  'BSP': '#DBACFF',         // CMX Lilac
};

// Lighter versions for background shading (8% opacity effect)
const SERVICE_LINE_BG_COLORS = {
  'Radiology': 'rgba(151, 61, 218, 0.06)',   // Purple tint
  'RAD': 'rgba(151, 61, 218, 0.06)',
  'Surgery': 'rgba(254, 110, 78, 0.06)',     // Coral tint
  'SURG': 'rgba(254, 110, 78, 0.06)',
  'Pathology': 'rgba(207, 193, 127, 0.08)',  // Gold tint (slightly more visible)
  'PATH': 'rgba(207, 193, 127, 0.08)',
  'BSP': 'rgba(219, 172, 255, 0.08)',        // Lilac tint
};

const ACCEPTABILITY_COLORS = {
  'Acceptable': '#28a745',
  'Not Acceptable': '#dc3545',
};

const SEVERITY_LEGEND = [
  { key: '0_IDEAL', label: 'Ideal', color: '#28a745' },
  { key: '1_LOW', label: 'Low', color: '#17a2b8' },
  { key: '2_MEDIUM', label: 'Medium', color: '#ffc107' },
  { key: '3_HIGH', label: 'High', color: '#fd7e14' },
  { key: '5_CRITICAL', label: 'Critical', color: '#dc3545' }
];

const getLabel = (field) => {
  const labels = {
    'total_rubric_points': 'Total Score',
    'icd_rubric_points': 'ICD Score',
    'cpt_rubric_points': 'CPT Score',
    'modifier_rubric_points': 'Modifier Score',
    'total_rubric_deductions': 'Total Deductions',
    'case_category': 'Case Category',
    'service_line': 'Service Line',
    '_severity': 'Severity',
    'total_acceptability': 'Acceptability',
    'health_system': 'Health System',
    'gender': 'Gender',
  };
  return labels[field] || field.replace(/_/g, ' ');
};

/**
 * ValidationScatterChart - Horizontal service line grouping with CMX colors
 */
const ValidationScatterChart = ({ 
  data = [], 
  xField = 'total_rubric_points',
  yField = 'case_category',
  colorField = '_severity',
  sizeField = 'count',
  aggregation = { enabled: true },
  selectedCases = null,
  onBrush,
  className 
}) => {
  const svgRef = useRef(null);
  const wrapperRef = useRef(null);
  const [hoverInfo, setHoverInfo] = useState(null);

  const getValue = (obj, path) => {
    if (!path || !obj) return undefined;
    if (path.includes('.')) {
      return path.split('.').reduce((o, k) => (o || {})[k], obj);
    }
    return obj[path];
  };

  // Group data by service line
  const groupedData = useMemo(() => {
    if (!data || data.length === 0) return { serviceLines: [], groups: {} };
    
    const byServiceLine = d3.group(data, d => d.service_line || 'Unknown');
    
    const serviceLineOrder = ['Radiology', 'RAD', 'Surgery', 'SURG', 'Pathology', 'PATH', 'BSP'];
    const serviceLines = Array.from(byServiceLine.keys()).sort((a, b) => {
      const aIdx = serviceLineOrder.indexOf(a);
      const bIdx = serviceLineOrder.indexOf(b);
      if (aIdx !== -1 && bIdx !== -1) return aIdx - bIdx;
      if (aIdx !== -1) return -1;
      if (bIdx !== -1) return 1;
      return a.localeCompare(b);
    });
    
    const groups = {};
    serviceLines.forEach(sl => {
      const cases = byServiceLine.get(sl) || [];
      const yValues = Array.from(new Set(cases.map(c => getValue(c, yField) ?? 'Other'))).sort();
      groups[sl] = { cases, yValues };
    });
    
    return { serviceLines, groups };
  }, [data, yField]);

  // Aggregation
  const displayData = useMemo(() => {
    if (!data || data.length === 0) return [];
    if (!aggregation?.enabled) return data;

    const keyFields = ['service_line', yField, xField];
    
    const getCompositeKey = (d) => keyFields.map(f => {
      const val = getValue(d, f);
      if (typeof val === 'number') return Math.round(val * 10) / 10;
      return val !== undefined && val !== null ? String(val) : 'Unknown';
    }).join('|');
    
    const groups = d3.rollup(
      data,
      v => {
        const first = v[0];
        return {
          case_id: `agg-${getCompositeKey(first)}`,
          service_line: first.service_line,
          _xValue: getValue(first, xField),
          _yValue: getValue(first, yField),
          _colorValue: getValue(first, colorField),
          count: v.length,
          _cases: v
        };
      },
      d => getCompositeKey(d)
    );
    
    return Array.from(groups.values());
  }, [data, xField, yField, colorField, aggregation]);

  // Y layout
  const yLayout = useMemo(() => {
    if (groupedData.serviceLines.length === 0) return {};
    
    const totalYValues = Object.values(groupedData.groups).reduce((sum, g) => sum + Math.max(g.yValues.length, 1), 0);
    
    let currentY = 0;
    const layout = {};
    
    groupedData.serviceLines.forEach(sl => {
      const group = groupedData.groups[sl];
      const yCount = Math.max(group.yValues.length, 1);
      const height = yCount / totalYValues;
      
      layout[sl] = {
        start: currentY,
        height,
        yValues: {}
      };
      
      group.yValues.forEach((yVal, i) => {
        layout[sl].yValues[yVal] = currentY + (i + 0.5) * (height / yCount);
      });
      
      if (group.yValues.length === 0) {
        layout[sl].yValues['Other'] = currentY + height / 2;
      }
      
      currentY += height;
    });
    
    return layout;
  }, [groupedData]);

  // Color scale
  const colorScale = useMemo(() => {
    if (colorField === '_severity' || colorField === 'overall_final_category') {
      return (val) => SEVERITY_COLORS[val] || '#999';
    }
    if (colorField === 'service_line') {
      return (val) => SERVICE_LINE_COLORS[val] || '#999';
    }
    if (colorField.includes('acceptability')) {
      return (val) => ACCEPTABILITY_COLORS[val] || '#999';
    }
    return d3.scaleOrdinal(d3.schemeTableau10);
  }, [colorField]);

  const colorValues = useMemo(() => {
    if (!displayData || displayData.length === 0) return [];
    const getColorVal = (d) => aggregation?.enabled ? d._colorValue : getValue(d, colorField);
    return Array.from(new Set(displayData.map(d => getColorVal(d)))).filter(v => v != null).sort();
  }, [displayData, colorField, aggregation]);

  // Draw chart
  useEffect(() => {
    if (!displayData || displayData.length === 0 || !wrapperRef.current) return;

    const width = wrapperRef.current.clientWidth || 600;
    const height = wrapperRef.current.clientHeight || 400;
    // Increased left margin for category labels
    const margin = { top: 20, right: 20, bottom: 45, left: 120 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    const container = d3.select(svgRef.current);
    container.selectAll('*').remove();
    
    const svg = container
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('class', 'chart-area')
      .attr('transform', `translate(${margin.left},${margin.top})`);

    // X Scale
    const xIsNumerical = typeof getValue(displayData[0], aggregation?.enabled ? '_xValue' : xField) === 'number';
    
    let xScale;
    if (xIsNumerical) {
      const xVals = displayData.map(d => aggregation?.enabled ? d._xValue : getValue(d, xField)).filter(v => v != null);
      const xMin = Math.min(0, d3.min(xVals) || 0);
      const xMax = Math.max(10, d3.max(xVals) || 10);
      xScale = d3.scaleLinear().domain([xMin - 0.3, xMax + 0.3]).range([0, chartWidth]);
    } else {
      const xDomain = Array.from(new Set(displayData.map(d => aggregation?.enabled ? d._xValue : getValue(d, xField) || 'Unknown'))).sort();
      xScale = d3.scalePoint().domain(xDomain).range([0, chartWidth]).padding(0.5);
    }

    // Y Scale
    const yScale = d3.scaleLinear().domain([0, 1]).range([0, chartHeight]);

    // Size scale
    let sizeScale = () => 5;
    if (sizeField === 'count' && aggregation?.enabled) {
      const countExtent = d3.extent(displayData, d => d.count || 1);
      sizeScale = d3.scaleSqrt().domain(countExtent).range([4, 16]);
    } else if (sizeField !== 'fixed' && sizeField !== 'count') {
      const sizeVals = displayData.map(d => getValue(d, sizeField) || 0);
      const sizeExtent = d3.extent(sizeVals);
      if (sizeExtent[0] !== sizeExtent[1]) {
        sizeScale = d3.scaleSqrt().domain(sizeExtent).range([4, 14]);
      }
    }

    // Draw service line zones FIRST (background shading)
    groupedData.serviceLines.forEach((sl, idx) => {
      const layout = yLayout[sl];
      if (!layout) return;
      
      const zoneTop = yScale(layout.start);
      const zoneHeight = yScale(layout.start + layout.height) - zoneTop;
      
      // Background shading rectangle
      svg.append('rect')
        .attr('x', 0)
        .attr('y', zoneTop)
        .attr('width', chartWidth)
        .attr('height', zoneHeight)
        .attr('fill', SERVICE_LINE_BG_COLORS[sl] || 'transparent')
        .attr('rx', 2);
    });

    // X axis (bottom)
    const xAxis = d3.axisBottom(xScale).ticks(xIsNumerical ? 10 : null);
    svg.append('g')
      .attr('class', 'axis-x')
      .attr('transform', `translate(0,${chartHeight})`)
      .call(xAxis);

    // X axis label
    svg.append('text')
      .attr('x', chartWidth / 2)
      .attr('y', chartHeight + 35)
      .attr('fill', '#495057')
      .attr('text-anchor', 'middle')
      .style('font-size', '0.6rem')
      .style('font-weight', '600')
      .style('text-transform', 'uppercase')
      .text(getLabel(xField));

    // Vertical grid lines
    if (xIsNumerical) {
      svg.append('g')
        .attr('class', 'grid-x')
        .attr('opacity', 0.08)
        .call(d3.axisBottom(xScale).tickSize(chartHeight).tickFormat(''));
    }

    // Draw service line labels and separators
    groupedData.serviceLines.forEach((sl, idx) => {
      const layout = yLayout[sl];
      if (!layout) return;
      
      const zoneTop = yScale(layout.start);
      const zoneHeight = yScale(layout.start + layout.height) - zoneTop;
      
      // Service line label - RIGHT of Y-axis, at TOP of segment
      // Position it inside the chart area, near the top of the zone
      svg.append('text')
        .attr('x', 8)
        .attr('y', zoneTop + 14)
        .attr('text-anchor', 'start')
        .attr('fill', SERVICE_LINE_COLORS[sl] || '#495057')
        .style('font-size', '0.7rem')
        .style('font-weight', '700')
        .style('letter-spacing', '0.5px')
        .text(sl);
      
      // HORIZONTAL dashed separator line (skip first)
      if (idx > 0) {
        svg.append('line')
          .attr('x1', -margin.left + 10)
          .attr('y1', zoneTop)
          .attr('x2', chartWidth)
          .attr('y2', zoneTop)
          .attr('stroke', SERVICE_LINE_COLORS[sl] || '#6c757d')
          .attr('stroke-width', 1)
          .attr('stroke-dasharray', '6,4')
          .attr('opacity', 0.4);
      }
      
      // Y value labels (category names) - on the left, with more space
      const group = groupedData.groups[sl];
      group.yValues.forEach((yVal) => {
        const yPos = yScale(layout.yValues[yVal]);
        svg.append('text')
          .attr('x', -8)
          .attr('y', yPos)
          .attr('text-anchor', 'end')
          .attr('dominant-baseline', 'middle')
          .attr('fill', '#6c757d')
          .style('font-size', '0.6rem')
          .text(String(yVal).length > 16 ? String(yVal).slice(0, 14) + '…' : yVal);
      });
    });

    // Selection helpers
    const selectedIds = selectedCases && selectedCases.length > 0 
      ? new Set(selectedCases.map(c => c.case_id)) 
      : null;

    const isSelected = (d) => {
      if (!selectedIds) return false;
      if (d._cases && d._cases.length > 0) {
        return d._cases.some(c => selectedIds.has(c.case_id));
      }
      return selectedIds.has(d.case_id);
    };

    const getOpacity = (d) => selectedIds ? (isSelected(d) ? 0.9 : 0.3) : 0.75;

    // Position helpers
    const getX = (d) => {
      const xVal = aggregation?.enabled ? d._xValue : getValue(d, xField);
      const pos = xScale(xVal ?? 0);
      return pos + (xIsNumerical ? stableJitter(d.case_id, 'x') * 0.3 : stableJitter(d.case_id, 'x'));
    };

    const getY = (d) => {
      const sl = d.service_line || 'Unknown';
      const yVal = aggregation?.enabled ? d._yValue : getValue(d, yField);
      const layout = yLayout[sl];
      if (!layout) return chartHeight / 2;
      const pos = layout.yValues[yVal] ?? layout.yValues['Other'] ?? (layout.start + layout.height / 2);
      return yScale(pos) + stableJitter(d.case_id, 'y');
    };

    const getColorValue = (d) => aggregation?.enabled ? d._colorValue : getValue(d, colorField);
    
    const getSizeValue = (d) => {
      if (sizeField === 'count') return d.count || 1;
      if (sizeField === 'fixed') return 0;
      return getValue(d, sizeField) || 0;
    };

    // Draw dots
    const dotsGroup = svg.append('g').attr('class', 'dots-area');
    
    dotsGroup.selectAll('circle')
      .data(displayData, d => d.case_id)
      .join('circle')
      .attr('cx', d => getX(d))
      .attr('cy', d => getY(d))
      .attr('r', d => sizeScale(getSizeValue(d)))
      .attr('fill', d => colorScale(getColorValue(d) || 'Unknown'))
      .attr('stroke', d => isSelected(d) ? '#973DDA' : 'white')
      .attr('stroke-width', d => isSelected(d) ? 2.5 : 1)
      .attr('opacity', d => getOpacity(d))
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        d3.select(this)
          .attr('opacity', 1)
          .attr('stroke', '#973DDA')
          .attr('stroke-width', 2.5);
        
        dotsGroup.selectAll('circle')
          .filter(other => other.case_id !== d.case_id)
          .attr('opacity', 0.15);
        
        setHoverInfo({
          caseId: d.case_id,
          serviceLine: d.service_line,
          xValue: aggregation?.enabled ? d._xValue : getValue(d, xField),
          yValue: aggregation?.enabled ? d._yValue : getValue(d, yField),
          colorValue: getColorValue(d),
          count: d.count || 1
        });
      })
      .on('mouseleave', function(event, d) {
        d3.select(this)
          .attr('stroke', isSelected(d) ? '#973DDA' : 'white')
          .attr('stroke-width', isSelected(d) ? 2.5 : 1)
          .attr('opacity', getOpacity(d));
        
        dotsGroup.selectAll('circle')
          .attr('opacity', dd => getOpacity(dd));
        
        setHoverInfo(null);
      })
      .on('click', function(event, d) {
        event.stopPropagation();
        if (onBrush) {
          const cases = d._cases ? d._cases : [d];
          if (isSelected(d)) {
            const casesToRemove = new Set(cases.map(c => c.case_id));
            const newSelection = (selectedCases || []).filter(c => !casesToRemove.has(c.case_id));
            onBrush(newSelection);
          } else {
            const existingIds = new Set((selectedCases || []).map(c => c.case_id));
            const newCases = cases.filter(c => !existingIds.has(c.case_id));
            onBrush([...(selectedCases || []), ...newCases]);
          }
        }
      });

    // Brush
    const brush = d3.brush()
      .extent([[0, 0], [chartWidth, chartHeight]])
      .on('end', (event) => {
        if (!event.sourceEvent) return;
        
        if (!event.selection) {
          onBrush && onBrush([]);
          return;
        }

        const [[x0, y0], [x1, y1]] = event.selection;
        
        const selected = displayData.filter(d => {
          const cx = getX(d);
          const cy = getY(d);
          return cx >= x0 && cx <= x1 && cy >= y0 && cy <= y1;
        });

        const selectedCasesList = aggregation?.enabled 
          ? selected.flatMap(d => d._cases || [d])
          : selected;

        onBrush && onBrush(selectedCasesList);
      });

    const brushGroup = svg.append('g').attr('class', 'brush');
    brushGroup.call(brush);
    dotsGroup.raise();

  }, [displayData, xField, yField, colorField, sizeField, aggregation, selectedCases, onBrush, groupedData, yLayout, colorScale]);

  // Legend
  const legendItems = useMemo(() => {
    if (colorField === '_severity' || colorField === 'overall_final_category') {
      return SEVERITY_LEGEND.filter(item => colorValues.includes(item.key));
    }
    if (colorField === 'service_line') {
      return colorValues.map(val => ({
        key: val,
        label: val,
        color: SERVICE_LINE_COLORS[val] || '#999'
      }));
    }
    return colorValues.map(val => ({
      key: val,
      label: String(val),
      color: colorScale(val)
    }));
  }, [colorField, colorValues, colorScale]);

  return (
    <div className={clsx('w-100 h-100 d-flex flex-column', className)}>
      {/* Legend */}
      {legendItems.length > 0 && (
        <div style={{
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center',
          gap: '6px',
          padding: '4px 8px',
          borderBottom: '1px solid var(--line, #e9ecef)',
          background: 'rgba(151, 61, 218, 0.03)',
          flexShrink: 0,
          minHeight: '24px',
          flexWrap: 'wrap',
        }}>
          <span style={{ fontSize: '0.55rem', color: '#6c757d', textTransform: 'uppercase', letterSpacing: '0.3px' }}>
            Color: <span style={{ fontWeight: 600, color: '#495057' }}>{getLabel(colorField)}</span>
          </span>
          {legendItems.map(item => (
            <div key={item.key} style={{
              display: 'flex',
              alignItems: 'center',
              gap: '3px',
              padding: '2px 5px',
              borderRadius: '3px',
              background: '#fff',
              border: '1px solid #e9ecef',
            }}>
              <span style={{
                width: '8px',
                height: '8px',
                borderRadius: '2px',
                background: item.color,
              }} />
              <span style={{ fontSize: '9px', fontWeight: 500, color: '#495057' }}>
                {String(item.label).length > 10 ? String(item.label).slice(0, 8) + '…' : item.label}
              </span>
            </div>
          ))}
        </div>
      )}

      {/* Chart */}
      <div ref={wrapperRef} className="flex-grow-1 position-relative" style={{ minHeight: 0 }}>
        <svg ref={svgRef} style={{ overflow: 'visible', width: '100%', height: '100%' }}></svg>
        {(!displayData || displayData.length === 0) && (
          <div className="position-absolute top-50 start-50 translate-middle text-muted">
            No data available
          </div>
        )}
      </div>

      {/* Info Bar */}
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
            <span style={{
              padding: '2px 6px',
              borderRadius: '3px',
              background: SERVICE_LINE_COLORS[hoverInfo.serviceLine] || '#6c757d',
              color: '#fff',
              fontSize: '10px',
              fontWeight: 700,
            }}>
              {hoverInfo.serviceLine}
            </span>
            
            <span style={{ fontWeight: 500, color: '#212529' }}>
              {hoverInfo.count > 1 
                ? `${hoverInfo.count} cases`
                : (hoverInfo.caseId?.length > 16 
                    ? `${hoverInfo.caseId.slice(0, 6)}...${hoverInfo.caseId.slice(-6)}`
                    : hoverInfo.caseId)
              }
            </span>
            
            <span style={{ color: '#adb5bd' }}>|</span>
            
            <span style={{ color: '#6c757d' }}>
              {getLabel(xField)}: <strong>{typeof hoverInfo.xValue === 'number' ? hoverInfo.xValue.toFixed(2) : hoverInfo.xValue}</strong>
            </span>
            
            <span style={{ color: '#adb5bd' }}>|</span>
            
            <span style={{ color: '#6c757d' }}>
              {getLabel(yField)}: <strong>{hoverInfo.yValue}</strong>
            </span>
          </>
        ) : (
          <span style={{ color: '#adb5bd', fontStyle: 'italic' }}>
            {selectedCases && selectedCases.length > 0 
              ? <><strong style={{ color: '#6c757d' }}>{selectedCases.length}</strong> case{selectedCases.length > 1 ? 's' : ''} selected</>
              : 'Hover over a point for details, brush to select, or click to toggle'}
          </span>
        )}
      </div>
    </div>
  );
};

export default ValidationScatterChart;
