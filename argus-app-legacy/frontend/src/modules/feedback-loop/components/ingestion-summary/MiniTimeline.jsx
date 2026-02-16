/**
 * MiniTimeline - Focused D3 component for batch chain visualization
 * 
 * Renders a horizontal timeline with connected circles representing batches.
 * Circle size = batch volume. Selected batches are highlighted.
 */
import React, { useRef, useEffect, useCallback } from 'react';
import * as d3 from 'd3';

const CONFIG = {
  height: 32,
  padding: { left: 8, right: 8 },
  minRadius: 3,
  maxRadius: 10,
  colors: {
    chain: '#e0e3e8',
    chainSelected: '#b39ddb',
    circleDefault: '#e8eaed',
    circleDefaultStroke: '#c4c8cc',
    circleSelected: '#ffffff',
    circleSelectedStroke: '#7e57c2',
    circleHover: '#ede7f6',
  }
};

export default function MiniTimeline({
  batches = [],
  selectedDates = new Set(),
  dateExtent,
  maxCount,
  onToggle,
  onHover,
  onLeave,
}) {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  
  const render = useCallback(() => {
    if (!svgRef.current || !containerRef.current || batches.length === 0) return;
    
    const container = containerRef.current;
    const width = container.clientWidth;
    if (width === 0) return;
    
    const svg = d3.select(svgRef.current)
      .attr('width', width)
      .attr('height', CONFIG.height);
    
    const plotWidth = width - CONFIG.padding.left - CONFIG.padding.right;
    const cy = CONFIG.height / 2;
    
    // Scales
    const xScale = d3.scaleTime()
      .domain(dateExtent)
      .range([0, plotWidth]);
    
    const rScale = d3.scaleLinear()
      .domain([0, maxCount])
      .range([CONFIG.minRadius, CONFIG.maxRadius]);
    
    // Clear previous content
    svg.selectAll('*').remove();
    
    const g = svg.append('g')
      .attr('transform', `translate(${CONFIG.padding.left}, 0)`);
    
    // Base chain line
    const lineGenerator = d3.line()
      .x(d => xScale(d.batchDate))
      .y(cy)
      .curve(d3.curveMonotoneX);
    
    g.append('path')
      .datum(batches)
      .attr('fill', 'none')
      .attr('stroke', CONFIG.colors.chain)
      .attr('stroke-width', 1.5)
      .attr('d', lineGenerator);
    
    // Selected chain overlay
    const selectedBatches = batches.filter(b => selectedDates.has(b.date));
    if (selectedBatches.length >= 2) {
      g.append('path')
        .datum(selectedBatches)
        .attr('fill', 'none')
        .attr('stroke', CONFIG.colors.chainSelected)
        .attr('stroke-width', 2)
        .attr('d', lineGenerator);
    }
    
    // Circles
    g.selectAll('circle.batch')
      .data(batches, d => d.date)
      .join('circle')
      .attr('class', 'batch')
      .attr('cx', d => xScale(d.batchDate))
      .attr('cy', cy)
      .attr('r', d => rScale(d.total_count))
      .attr('fill', d => selectedDates.has(d.date) 
        ? CONFIG.colors.circleSelected 
        : CONFIG.colors.circleDefault)
      .attr('stroke', d => selectedDates.has(d.date) 
        ? CONFIG.colors.circleSelectedStroke 
        : CONFIG.colors.circleDefaultStroke)
      .attr('stroke-width', d => selectedDates.has(d.date) ? 2 : 1)
      .style('cursor', 'pointer')
      .on('click', function(event, d) {
        event.stopPropagation();
        onToggle?.(d.date);
      })
      .on('mouseenter', function(event, d) {
        d3.select(this)
          .attr('stroke', CONFIG.colors.circleSelectedStroke)
          .attr('stroke-width', 2);
        onHover?.(d);
      })
      .on('mouseleave', function(event, d) {
        d3.select(this)
          .attr('stroke', selectedDates.has(d.date) 
            ? CONFIG.colors.circleSelectedStroke 
            : CONFIG.colors.circleDefaultStroke)
          .attr('stroke-width', selectedDates.has(d.date) ? 2 : 1);
        onLeave?.();
      });
    
  }, [batches, selectedDates, dateExtent, maxCount, onToggle, onHover, onLeave]);
  
  // Render on mount and when dependencies change
  useEffect(() => {
    render();
  }, [render]);
  
  // Handle resize
  useEffect(() => {
    if (!containerRef.current) return;
    
    const resizeObserver = new ResizeObserver(() => {
      render();
    });
    
    resizeObserver.observe(containerRef.current);
    return () => resizeObserver.disconnect();
  }, [render]);
  
  if (batches.length === 0) {
    return (
      <div className="mini-timeline-empty">
        <span>No batches</span>
      </div>
    );
  }
  
  return (
    <div ref={containerRef} className="mini-timeline">
      <svg ref={svgRef} />
    </div>
  );
}

