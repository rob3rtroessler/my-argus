// MultiHistogramChart - 4 side-by-side D3 histograms for Quality Report
// Shows Total, CPT, ICD, and Modifier score distributions

import React, { useEffect, useRef, useCallback } from 'react';
import * as d3 from 'd3';

// Corporate colors for each histogram type
const HISTOGRAM_COLORS = {
  total_new_score: 'var(--cmx-purple, #973DDA)',
  cpt_new_score: 'var(--cmx-coral, #E74C3C)',
  icd_new_score: 'var(--cmx-gold, #F1C40F)',
  modifier_new_score: 'var(--cmx-lilac, #C9A0DC)',
};

const SCORE_FIELDS = [
  { key: 'total_new_score', label: 'Total' },
  { key: 'cpt_new_score', label: 'CPT' },
  { key: 'icd_new_score', label: 'ICD' },
  { key: 'modifier_new_score', label: 'Mod' },
];

const MultiHistogramChart = ({
  data = [],
  selectedRange = null, // { field, min, max } or null
  onBrush,
  onHover,
}) => {
  const containerRef = useRef(null);
  const svgRefs = useRef([]);

  // Calculate metrics for a field
  const getMetrics = useCallback((field) => {
    if (!data || data.length === 0) return { avg: 0, acceptability: 0 };
    
    const scores = data.map(d => d[field] || 0);
    const avg = d3.mean(scores) || 0;
    const acceptable = scores.filter(s => s >= 9.8).length;
    const acceptability = (acceptable / scores.length) * 100;
    
    return { avg, acceptability };
  }, [data]);

  // Draw a single histogram
  const drawHistogram = useCallback((svgElement, field, index) => {
    if (!svgElement || !data || data.length === 0) return;

    const svg = d3.select(svgElement);
    svg.selectAll('*').remove();

    const rect = svgElement.parentElement.getBoundingClientRect();
    const width = rect.width || 120;
    const height = rect.height || 50;
    const margin = { top: 2, right: 2, bottom: 12, left: 2 };
    const chartWidth = width - margin.left - margin.right;
    const chartHeight = height - margin.top - margin.bottom;

    const g = svg
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('transform', `translate(${margin.left},${margin.top})`);

    // Get scores for this field
    const scores = data.map(d => d[field] || 0);
    const dataMin = d3.min(scores) || 0;
    const domainMin = dataMin >= 9 ? 9 : Math.floor(dataMin);
    const domainMax = 10;

    // Create histogram bins
    const histogram = d3.histogram()
      .domain([domainMin, domainMax])
      .thresholds(25);
    const bins = histogram(scores);

    // Scales
    const xScale = d3.scaleLinear()
      .domain([domainMin, domainMax])
      .range([0, chartWidth]);

    const maxY = d3.max(bins, d => d.length) || 1;
    const yScale = d3.scaleLinear()
      .domain([0, maxY * 1.1])
      .range([chartHeight, 0]);

    // Get color for this histogram
    const barColor = HISTOGRAM_COLORS[field];

    // Threshold line at 9.8 (subtle background)
    const thresholdX = xScale(9.8);
    if (thresholdX >= 0 && thresholdX <= chartWidth) {
      g.append('line')
        .attr('x1', thresholdX)
        .attr('x2', thresholdX)
        .attr('y1', 0)
        .attr('y2', chartHeight)
        .attr('stroke', '#dee2e6')
        .attr('stroke-width', 1)
        .attr('stroke-dasharray', '2,2');
    }

    // Bars
    g.selectAll('rect.bar')
      .data(bins)
      .join('rect')
      .attr('class', 'bar')
      .attr('x', d => xScale(d.x0))
      .attr('y', d => yScale(d.length))
      .attr('width', d => Math.max(0, xScale(d.x1) - xScale(d.x0) - 1))
      .attr('height', d => chartHeight - yScale(d.length))
      .attr('fill', barColor)
      .attr('opacity', d => {
        // Dim bars outside selected range
        if (selectedRange && selectedRange.field === field) {
          const midpoint = (d.x0 + d.x1) / 2;
          return (midpoint >= selectedRange.min && midpoint <= selectedRange.max) ? 0.9 : 0.25;
        }
        return 0.75;
      })
      .attr('rx', 1)
      .style('cursor', 'pointer')
      .on('mouseenter', function(event, d) {
        d3.select(this).attr('opacity', 1);
        if (onHover && d.length > 0) {
          onHover({ 
            field,
            label: SCORE_FIELDS[index].label,
            count: d.length, 
            min: d.x0.toFixed(2), 
            max: d.x1.toFixed(2),
          });
        }
      })
      .on('mouseleave', function() {
        const isSelected = selectedRange && selectedRange.field === field;
        d3.select(this).attr('opacity', isSelected ? 0.9 : 0.75);
        if (onHover) onHover(null);
      });

    // Simplified X-axis (only min and 10)
    const xAxis = d3.axisBottom(xScale)
      .tickValues([domainMin, 10])
      .tickSize(2);

    g.append('g')
      .attr('transform', `translate(0,${chartHeight})`)
      .call(xAxis)
      .call(g => g.select('.domain').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick line').attr('stroke', '#e9ecef'))
      .call(g => g.selectAll('.tick text').attr('fill', '#adb5bd').attr('font-size', '7px'));

    // Brush
    if (onBrush) {
      const brushGroup = g.append('g').attr('class', 'brush');
      
      const brush = d3.brushX()
        .extent([[0, 0], [chartWidth, chartHeight]])
        .on('end', (event) => {
          if (!event.sourceEvent) return;
          
          if (!event.selection) {
            onBrush(null);
            return;
          }
          const [x0, x1] = event.selection;
          const min = xScale.invert(x0);
          const max = xScale.invert(x1);
          onBrush({ field, min, max });
        });

      brushGroup.call(brush);

      // Style the brush selection with the histogram color
      brushGroup.selectAll('.selection')
        .attr('fill', barColor)
        .attr('fill-opacity', 0.2)
        .attr('stroke', barColor);

      // Apply external selection if this is the selected field
      if (selectedRange && selectedRange.field === field) {
        const x0 = xScale(Math.max(selectedRange.min, domainMin));
        const x1 = xScale(Math.min(selectedRange.max, domainMax));
        brushGroup.call(brush.move, [x0, x1]);
      }
    }

  }, [data, selectedRange, onBrush, onHover]);

  // Draw all histograms
  useEffect(() => {
    SCORE_FIELDS.forEach((fieldConfig, index) => {
      if (svgRefs.current[index]) {
        drawHistogram(svgRefs.current[index], fieldConfig.key, index);
      }
    });
  }, [data, selectedRange, drawHistogram]);

  if (!data || data.length === 0) {
    return (
      <div className="d-flex align-items-center justify-content-center h-100 text-muted">
        No data available
      </div>
    );
  }

  return (
    <div className="d-flex gap-3 h-100 w-100" ref={containerRef}>
      {SCORE_FIELDS.map((fieldConfig, index) => {
        const metrics = getMetrics(fieldConfig.key);
        const isSelected = selectedRange?.field === fieldConfig.key;
        const color = HISTOGRAM_COLORS[fieldConfig.key];
        
        return (
          <div 
            key={fieldConfig.key} 
            className="flex-fill d-flex flex-column"
            style={{ 
              minWidth: 0,
              border: `1px solid ${isSelected ? color : '#e9ecef'}`,
              borderRadius: '8px',
              backgroundColor: isSelected ? 'rgba(151, 61, 218, 0.02)' : 'white',
              transition: 'all 0.15s ease',
              overflow: 'hidden',
            }}
          >
            {/* Header: Label + KPIs */}
            <div 
              className="px-3 py-2"
              style={{ 
                borderBottom: `2px solid ${color}`,
                backgroundColor: 'rgba(0,0,0,0.015)',
              }}
            >
              {/* Label - centered */}
              <div 
                className="text-center"
                style={{ 
                  fontSize: '0.65rem', 
                  fontWeight: 600, 
                  letterSpacing: '0.5px',
                  color: color,
                  textTransform: 'uppercase',
                  marginBottom: '8px',
                }}
              >
                {fieldConfig.label}
              </div>
              
              {/* KPIs - two equal-width boxes in category color */}
              <div className="d-flex gap-2">
                {/* Avg Score */}
                <div 
                  className="text-center py-1 px-2"
                  style={{ 
                    flex: '1 1 0',
                    backgroundColor: `color-mix(in srgb, ${color} 10%, white)`,
                    borderRadius: '4px',
                    border: `1px solid color-mix(in srgb, ${color} 25%, transparent)`,
                  }}
                >
                  <div style={{ fontSize: '0.55rem', color: color, textTransform: 'uppercase', letterSpacing: '0.3px', marginBottom: '2px', opacity: 0.8 }}>
                    Avg Score
                  </div>
                  <div style={{ fontSize: '0.95rem', fontWeight: 600, color: '#212529', lineHeight: 1 }}>
                    {metrics.avg.toFixed(2)}
                  </div>
                </div>
                
                {/* Acceptability */}
                <div 
                  className="text-center py-1 px-2"
                  style={{ 
                    flex: '1 1 0',
                    backgroundColor: `color-mix(in srgb, ${color} 10%, white)`,
                    borderRadius: '4px',
                    border: `1px solid color-mix(in srgb, ${color} 25%, transparent)`,
                  }}
                >
                  <div style={{ fontSize: '0.55rem', color: color, textTransform: 'uppercase', letterSpacing: '0.3px', marginBottom: '2px', opacity: 0.8 }}>
                    ≥9.8
                  </div>
                  <div style={{ fontSize: '0.95rem', fontWeight: 600, color: '#212529', lineHeight: 1 }}>
                    {metrics.acceptability.toFixed(0)}%
                  </div>
                </div>
              </div>
            </div>
            
            {/* Chart - centered, proportional */}
            <div 
              className="flex-grow-1 d-flex align-items-center justify-content-center"
              style={{ minHeight: '40px' }}
            >
              <div style={{ width: '70%', height: '65%' }}>
                <svg 
                  ref={el => svgRefs.current[index] = el}
                  style={{ width: '100%', height: '100%', overflow: 'visible' }}
                />
              </div>
            </div>
          </div>
        );
      })}
    </div>
  );
};

export default MultiHistogramChart;
