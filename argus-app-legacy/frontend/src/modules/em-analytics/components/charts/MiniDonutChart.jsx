// MiniDonutChart - Small donut chart for breakdown visualization
// Used in EM Provider List for specialty and category breakdowns

import React, { useRef, useEffect, useState, useMemo } from 'react';
import * as d3 from 'd3';

const MiniDonutChart = ({
  data = [],           // Array of { label, count } or { label, value }
  size = 45,
  innerRadius = 12,
  useGreyscale = true,
  showLabel = true,    // Show label next to the donut
}) => {
  const svgRef = useRef(null);
  const [hoveredSlice, setHoveredSlice] = useState(null);

  // Calculate total and percentages
  const processedData = useMemo(() => {
    if (!data || data.length === 0) return { slices: [], total: 0, largest: null };
    
    const total = data.reduce((sum, d) => sum + (d.count || d.value || 0), 0);
    if (total === 0) return { slices: [], total: 0, largest: null };

    const slices = data.map(d => ({
      label: d.label || d.name || 'Unknown',
      value: d.count || d.value || 0,
      percentage: ((d.count || d.value || 0) / total) * 100
    })).sort((a, b) => b.value - a.value);

    return {
      slices,
      total,
      largest: slices[0]
    };
  }, [data]);

  // Draw the donut chart
  useEffect(() => {
    if (!svgRef.current || processedData.slices.length === 0) return;

    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const width = size;
    const height = size;
    const radius = Math.min(width, height) / 2;

    const g = svg
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('transform', `translate(${width / 2}, ${height / 2})`);

    // Pie generator
    const pie = d3.pie()
      .value(d => d.value)
      .sort((a, b) => b.value - a.value)
      .padAngle(0.02);

    // Arc generator
    const arc = d3.arc()
      .innerRadius(innerRadius)
      .outerRadius(radius - 2);

    // Greyscale color function
    const getColor = (index, total) => {
      if (useGreyscale) {
        const steps = Math.max(total, 6);
        const lightness = 80 - (index % steps) * (55 / steps);
        return `hsl(0, 0%, ${lightness}%)`;
      }
      return d3.schemeCategory10[index % 10];
    };

    // Draw arcs
    const arcs = pie(processedData.slices);
    
    g.selectAll('path')
      .data(arcs)
      .join('path')
      .attr('d', arc)
      .attr('fill', (d, i) => getColor(i, arcs.length))
      .attr('stroke', '#fff')
      .attr('stroke-width', 1)
      .style('cursor', 'pointer')
      .on('mouseenter', (event, d) => {
        d3.select(event.target)
          .attr('opacity', 0.7)
          .attr('stroke', 'var(--cmx-purple)')
          .attr('stroke-width', 2);
        setHoveredSlice(d.data);
      })
      .on('mouseleave', (event) => {
        d3.select(event.target)
          .attr('opacity', 1)
          .attr('stroke', '#fff')
          .attr('stroke-width', 1);
        setHoveredSlice(null);
      });

  }, [processedData, size, innerRadius, useGreyscale]);

  // Empty state
  if (processedData.slices.length === 0) {
    return (
      <div className="d-flex align-items-center gap-2">
        <div 
          style={{ 
            width: size, 
            height: size, 
            borderRadius: '50%', 
            backgroundColor: '#f8f9fa',
            border: '1px solid #dee2e6',
            display: 'flex',
            alignItems: 'center',
            justifyContent: 'center'
          }}
        >
          <span style={{ fontSize: '8px', color: '#adb5bd' }}>—</span>
        </div>
        {showLabel && (
          <span className="small text-muted" style={{ fontSize: '10px' }}>No data</span>
        )}
      </div>
    );
  }

  // Determine what to show in the label
  const displaySlice = hoveredSlice || processedData.largest;

  return (
    <div className="d-flex align-items-center gap-2">
      <svg ref={svgRef} style={{ flexShrink: 0 }} />
      {showLabel && displaySlice && (
        <div 
          className="small" 
          style={{ 
            fontSize: '10px', 
            color: '#6c757d',
            maxWidth: '120px',
            lineHeight: 1.2,
            wordBreak: 'break-word'
          }}
        >
          <span>{displaySlice.label}</span>
          <br />
          <span style={{ color: hoveredSlice ? 'var(--cmx-purple)' : 'inherit', fontWeight: hoveredSlice ? '600' : '400' }}>
            ({displaySlice.percentage.toFixed(1)}%)
          </span>
        </div>
      )}
    </div>
  );
};

export default MiniDonutChart;

