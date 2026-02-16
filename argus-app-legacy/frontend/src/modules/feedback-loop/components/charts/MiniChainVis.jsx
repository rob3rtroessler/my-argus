/**
 * MiniChainVis - Compact D3 timeline visualization for a single module row
 * 
 * Renders a chain of circles representing batch ingestions.
 * - Circle size = batch volume
 * - Grey chain = all batches
 * - Purple chain = selected batches
 * - Click to toggle selection
 * - Hover for batch info
 */
import React, { useRef, useEffect, useCallback, useMemo } from 'react';
import * as d3 from 'd3';

// Configuration
const CONFIG = {
  height: 32,
  padding: { left: 4, right: 4 },
  minRadius: 3,
  maxRadius: 10,
  chainWidth: 1.5,
  colors: {
    baseChain: '#d5d9de',
    selectedChain: '#7e57c2',
    hoverChain: '#b39ddb',
    circleUnsel: { fill: '#e4e7eb', stroke: '#b5bcc4' },
    circleSel: { fill: '#ffffff', stroke: '#7e57c2' },
    circleHover: { stroke: '#7e57c2' },
  },
};

export default function MiniChainVis({
  batches = [],
  selectedBatches = new Set(),
  maxCount = 1,
  dateExtent = [new Date(), new Date()],
  onBatchToggle,
  onBatchHover,
  onBatchLeave,
}) {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  
  // Memoize scales
  const scales = useMemo(() => {
    const width = containerRef.current?.clientWidth || 200;
    const plotWidth = Math.max(50, width - CONFIG.padding.left - CONFIG.padding.right);
    
    return {
      x: d3.scaleTime()
        .domain(dateExtent)
        .range([0, plotWidth]),
      r: d3.scaleLinear()
        .domain([0, maxCount])
        .range([CONFIG.minRadius, CONFIG.maxRadius]),
      plotWidth,
    };
  }, [dateExtent, maxCount]);
  
  // Render the visualization
  const render = useCallback(() => {
    if (!svgRef.current || !containerRef.current || batches.length === 0) return;
    
    const width = containerRef.current.clientWidth;
    if (width === 0) return; // Container not ready
    
    const plotWidth = Math.max(50, width - CONFIG.padding.left - CONFIG.padding.right);
    
    // Ensure dates are Date objects
    const extent = [
      dateExtent[0] instanceof Date ? dateExtent[0] : new Date(dateExtent[0]),
      dateExtent[1] instanceof Date ? dateExtent[1] : new Date(dateExtent[1]),
    ];
    
    const xScale = d3.scaleTime()
      .domain(extent)
      .range([0, plotWidth]);
    
    const rScale = d3.scaleLinear()
      .domain([0, maxCount])
      .range([CONFIG.minRadius, CONFIG.maxRadius]);
    
    const svg = d3.select(svgRef.current)
      .attr('width', width)
      .attr('height', CONFIG.height);
    
    const g = svg.selectAll('g.main')
      .data([1])
      .join('g')
      .attr('class', 'main')
      .attr('transform', `translate(${CONFIG.padding.left}, ${CONFIG.height / 2})`);
    
    // Line generator
    const lineGen = d3.line()
      .x(d => xScale(d.batchDate))
      .y(0)
      .curve(d3.curveMonotoneX);
    
    // Base chain (all batches)
    g.selectAll('path.base-chain')
      .data([batches])
      .join('path')
      .attr('class', 'base-chain')
      .attr('fill', 'none')
      .attr('stroke', CONFIG.colors.baseChain)
      .attr('stroke-width', CONFIG.chainWidth)
      .attr('d', lineGen);
    
    // Selected chain
    const selectedBatchList = batches.filter(b => selectedBatches.has(b.date));
    g.selectAll('path.selected-chain')
      .data([selectedBatchList.length > 1 ? selectedBatchList : []])
      .join('path')
      .attr('class', 'selected-chain')
      .attr('fill', 'none')
      .attr('stroke', CONFIG.colors.selectedChain)
      .attr('stroke-width', 2)
      .attr('d', d => d.length > 0 ? lineGen(d) : '');
    
    // Circles
    const circles = g.selectAll('circle.batch')
      .data(batches, d => d.date);
    
    circles.exit().remove();
    
    circles.enter()
      .append('circle')
      .attr('class', 'batch')
      .style('cursor', 'pointer')
      .merge(circles)
      .attr('cx', d => xScale(d.batchDate))
      .attr('cy', 0)
      .attr('r', d => rScale(d.total_count))
      .attr('fill', d => selectedBatches.has(d.date) 
        ? CONFIG.colors.circleSel.fill 
        : CONFIG.colors.circleUnsel.fill)
      .attr('stroke', d => selectedBatches.has(d.date) 
        ? CONFIG.colors.circleSel.stroke 
        : CONFIG.colors.circleUnsel.stroke)
      .attr('stroke-width', d => selectedBatches.has(d.date) ? 2 : 1)
      .on('mouseenter', function(event, d) {
        d3.select(this)
          .attr('stroke', CONFIG.colors.circleHover.stroke)
          .attr('stroke-width', 2);
        onBatchHover?.(d);
      })
      .on('mouseleave', function(event, d) {
        const isSelected = selectedBatches.has(d.date);
        d3.select(this)
          .attr('stroke', isSelected ? CONFIG.colors.circleSel.stroke : CONFIG.colors.circleUnsel.stroke)
          .attr('stroke-width', isSelected ? 2 : 1);
        onBatchLeave?.();
      })
      .on('click', function(event, d) {
        event.stopPropagation();
        onBatchToggle?.(d.date);
      });
      
  }, [batches, selectedBatches, maxCount, dateExtent, onBatchToggle, onBatchHover, onBatchLeave]);
  
  // Render on mount and when data changes
  useEffect(() => {
    render();
  }, [render]);
  
  // Handle resize
  useEffect(() => {
    if (!containerRef.current) return;
    
    const observer = new ResizeObserver(() => render());
    observer.observe(containerRef.current);
    
    return () => observer.disconnect();
  }, [render]);
  
  return (
    <div 
      ref={containerRef} 
      style={{ 
        width: '100%', 
        height: CONFIG.height,
        minWidth: 80,
      }}
    >
      <svg ref={svgRef} style={{ display: 'block' }} />
    </div>
  );
}

