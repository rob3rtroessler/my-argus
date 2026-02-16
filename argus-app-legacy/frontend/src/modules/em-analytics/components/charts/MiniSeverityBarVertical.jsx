// MiniSeverityBarVertical - Vertical stacked bar for Low/Med/High distribution
// Used in EM Provider List next to the average severity value

import React, { useRef, useEffect } from 'react';
import * as d3 from 'd3';

// Subtle colors matching legacy MiniEMBarVis
const COLORS = {
  low: '#8fb996',   // Soft green
  med: '#ffd93d',   // Soft yellow  
  high: '#ff8787',  // Soft rose/pink
};

const MiniSeverityBarVertical = ({
  low = 0,
  med = 0,
  high = 0,
  width = 16,
  height = 36,
}) => {
  const svgRef = useRef(null);

  useEffect(() => {
    if (!svgRef.current) return;

    const total = low + med + high;
    if (total === 0) return;

    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const margin = { top: 2, right: 2, bottom: 2, left: 2 };
    const plotWidth = width - margin.left - margin.right;
    const plotHeight = height - margin.top - margin.bottom;

    const g = svg
      .attr('width', width)
      .attr('height', height)
      .append('g')
      .attr('transform', `translate(${margin.left}, ${margin.top})`);

    // Calculate percentages and heights
    const pctLow = low / total;
    const pctMed = med / total;
    const pctHigh = high / total;

    const heightHigh = plotHeight * pctHigh;
    const heightMed = plotHeight * pctMed;
    const heightLow = plotHeight * pctLow;

    // Y positions (stacked from top: High -> Med -> Low)
    const yHigh = 0;
    const yMed = heightHigh;
    const yLow = heightHigh + heightMed;

    // Draw bars with subtle opacity
    // High (top) - red/pink
    if (heightHigh > 0) {
      g.append('rect')
        .attr('x', 0)
        .attr('y', yHigh)
        .attr('width', plotWidth)
        .attr('height', heightHigh)
        .attr('fill', COLORS.high)
        .attr('opacity', 0.85)
        .attr('rx', heightHigh === plotHeight ? 2 : 0);
    }

    // Medium (middle) - yellow
    if (heightMed > 0) {
      g.append('rect')
        .attr('x', 0)
        .attr('y', yMed)
        .attr('width', plotWidth)
        .attr('height', heightMed)
        .attr('fill', COLORS.med)
        .attr('opacity', 0.85);
    }

    // Low (bottom) - green
    if (heightLow > 0) {
      g.append('rect')
        .attr('x', 0)
        .attr('y', yLow)
        .attr('width', plotWidth)
        .attr('height', heightLow)
        .attr('fill', COLORS.low)
        .attr('opacity', 0.85)
        .attr('rx', heightLow === plotHeight ? 2 : 0);
    }

    // Add subtle divider lines
    if (pctHigh > 0 && pctMed > 0) {
      g.append('line')
        .attr('x1', 0).attr('x2', plotWidth)
        .attr('y1', heightHigh).attr('y2', heightHigh)
        .attr('stroke', '#fff')
        .attr('stroke-width', 0.5)
        .attr('opacity', 0.8);
    }
    if (pctMed > 0 && pctLow > 0) {
      g.append('line')
        .attr('x1', 0).attr('x2', plotWidth)
        .attr('y1', heightHigh + heightMed).attr('y2', heightHigh + heightMed)
        .attr('stroke', '#fff')
        .attr('stroke-width', 0.5)
        .attr('opacity', 0.8);
    }

  }, [low, med, high, width, height]);

  const total = low + med + high;
  if (total === 0) {
    return (
      <div 
        style={{ 
          width, 
          height, 
          backgroundColor: '#f8f9fa', 
          borderRadius: 2,
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'center'
        }}
      >
        <span style={{ fontSize: '8px', color: '#adb5bd' }}>—</span>
      </div>
    );
  }

  return <svg ref={svgRef} />;
};

export default MiniSeverityBarVertical;

