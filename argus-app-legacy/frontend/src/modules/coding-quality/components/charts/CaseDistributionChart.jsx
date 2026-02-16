import React, { useEffect, useRef } from 'react';
import * as d3 from 'd3';
import clsx from 'clsx';

/**
 * D3 Histogram for Case Distribution
 * 
 * Props:
 * - data: Array of case objects
 * - scoreField: Field to use for scoring (default: 'total_new_score')
 * - onBrush: Callback function(range) when a range is selected
 */
const CaseDistributionChart = ({ 
  data = [], 
  scoreField = 'total_new_score',
  selectedRange, // { min, max } or null
  onBrush,
  onHover, // Callback for hover info: { count, min, max } or null
  className 
}) => {
  const svgRef = useRef(null);
  const wrapperRef = useRef(null);

  // Re-render D3 chart when data or dimensions change
  useEffect(() => {
    if (!data || data.length === 0) return;
    
    const container = d3.select(svgRef.current);
    container.selectAll('*').remove();

    const containerWidth = wrapperRef.current.clientWidth || 600;
    const containerHeight = wrapperRef.current.clientHeight || 200;
    // Account for side labels (about 16px each side)
    const width = containerWidth - 40;
    const height = Math.max(100, containerHeight);
    const margin = { top: 4, right: 8, bottom: 24, left: 28 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    const svg = container
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('transform', `translate(${margin.left},${margin.top})`);

    // 1. Prepare Data - Dynamic domain based on data
    const scores = data.map(d => d[scoreField] || 0);
    const dataMin = d3.min(scores) || 0;
    const dataMax = 10; // Always max at 10
    
    // Dynamic min: use data min, but floor at 9 if all scores >= 9
    const domainMin = dataMin >= 9 ? 9 : Math.floor(dataMin);
    const domainMax = dataMax;
    
    // Create histogram with 50 buckets across the dynamic range
    const histogram = d3.histogram()
      .domain([domainMin, domainMax])
      .thresholds(50);
    
    const bins = histogram(scores);

    // 2. Scales
    const xScale = d3.scaleLinear()
      .domain([domainMin, domainMax])
      .range([0, chartWidth]);

    const maxY = d3.max(bins, d => d.length) || 1;
    const yScale = d3.scaleLinear()
      .domain([0, maxY * 1.1]) // Add headroom
      .range([chartHeight, 0]);

    // 3. Acceptability threshold background zones
    const thresholdX = xScale(9.8);
    
    // Needs Review zone (left of 9.8)
    svg.append('rect')
      .attr('x', 0)
      .attr('y', 0)
      .attr('width', Math.max(0, thresholdX))
      .attr('height', chartHeight)
      .attr('fill', 'rgba(220, 53, 69, 0.03)');
    
    // Acceptable zone (right of 9.8)
    svg.append('rect')
      .attr('x', thresholdX)
      .attr('y', 0)
      .attr('width', Math.max(0, chartWidth - thresholdX))
      .attr('height', chartHeight)
      .attr('fill', 'rgba(25, 135, 84, 0.03)');

    // 4. Axes
    const xAxis = d3.axisBottom(xScale)
      .tickValues(d3.range(Math.ceil(domainMin), domainMax + 1))
      .tickSize(3);
    const yAxis = d3.axisLeft(yScale).ticks(3).tickSize(3);

    svg.append('g')
      .attr('transform', `translate(0,${chartHeight})`)
      .call(xAxis)
      .call(g => g.select('.domain').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick line').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick text').attr('fill', '#868e96').attr('font-size', '9px'));

    svg.append('g')
      .call(yAxis)
      .call(g => g.select('.domain').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick line').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick text').attr('fill', '#868e96').attr('font-size', '9px'));

    // 5. Bars with hover interaction
    svg.selectAll('rect.bar')
      .data(bins)
      .join('rect')
      .attr('class', 'bar')
      .attr('x', d => xScale(d.x0))
      .attr('y', d => yScale(d.length))
      .attr('width', d => Math.max(0, xScale(d.x1) - xScale(d.x0) - 1))
      .attr('height', d => chartHeight - yScale(d.length))
      .attr('fill', '#973DDA')
      .attr('opacity', 0.8)
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        d3.select(this).attr('opacity', 1);
        if (onHover && d.length > 0) {
          onHover({ 
            count: d.length, 
            min: d.x0.toFixed(2), 
            max: d.x1.toFixed(2),
            type: 'hover'
          });
        }
      })
      .on('mouseleave', function() {
        d3.select(this).attr('opacity', 0.8);
        if (onHover) {
          onHover(null);
        }
      });

    // 6. Threshold line at 9.8
    if (thresholdX >= 0 && thresholdX <= chartWidth) {
      svg.append('line')
        .attr('x1', thresholdX)
        .attr('x2', thresholdX)
        .attr('y1', 0)
        .attr('y2', chartHeight)
        .attr('stroke', '#adb5bd')
        .attr('stroke-width', 1)
        .attr('stroke-dasharray', '4,3');
    }

    // 7. Brush
    if (onBrush) {
      const brushGroup = svg.append('g').attr('class', 'brush');
      
      const brush = d3.brushX()
        .extent([[0, 0], [chartWidth, chartHeight]])
        .on('end', (event) => {
          // Avoid infinite loop: only react to user events
          if (!event.sourceEvent) return;

          if (!event.selection) {
            onBrush(null);
            return;
          }
          const [x0, x1] = event.selection;
          const min = xScale.invert(x0);
          const max = xScale.invert(x1);
          onBrush({ min, max });
        });

      brushGroup.call(brush);

      // Apply external selection if present
      if (selectedRange) {
        const x0 = xScale(selectedRange.min);
        const x1 = xScale(selectedRange.max);
        brushGroup.call(brush.move, [x0, x1]);
      }
    }

  }, [data, scoreField, onBrush, selectedRange]); // Re-run effect when these props change

  return (
    <div ref={wrapperRef} className={clsx('w-100 h-100 d-flex align-items-center', className)}>
      {/* Left label - rotated */}
      {data && data.length > 0 && (
        <div style={{ 
          writingMode: 'vertical-rl',
          transform: 'rotate(180deg)',
          fontSize: '0.6rem', 
          fontWeight: 500, 
          letterSpacing: '0.5px',
          color: '#6c757d',
          textTransform: 'uppercase',
          marginRight: '4px'
        }}>
          Needs Review
        </div>
      )}
      
      {/* Chart */}
      <div style={{ flex: 1 }}>
        <svg ref={svgRef} style={{ overflow: 'visible' }}></svg>
        {(!data || data.length === 0) && (
          <div className="text-center text-muted py-5">No data available</div>
        )}
      </div>
      
      {/* Right label - rotated */}
      {data && data.length > 0 && (
        <div style={{ 
          writingMode: 'vertical-rl',
          fontSize: '0.6rem', 
          fontWeight: 500, 
          letterSpacing: '0.5px',
          color: '#6c757d',
          textTransform: 'uppercase',
          marginLeft: '4px'
        }}>
          Acceptable
        </div>
      )}
    </div>
  );
};

export default CaseDistributionChart;

