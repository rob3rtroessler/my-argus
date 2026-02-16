// E/M Scatter Chart with Brushable Histograms
// Layout: Top histogram (severity) | Scatter + Right histogram (volume)

import React, { useRef, useEffect, useImperativeHandle, forwardRef } from 'react';
import * as d3 from 'd3';

const EMScatterChart = forwardRef(({
  data = [],
  groupBy = 'provider',
  showBenchmarks = true,
  onBrush,
  onClick,
  onHover,
  selectedEntities = null,
}, ref) => {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  
  // Store brush references for programmatic clearing
  const brushRefs = useRef({ xBrush: null, yBrush: null, scatterBrush: null });
  // Track last highlighted point so we only update 2 circles on hover (not all N)
  const lastHighlightedRef = useRef(null);
  const hoverRafRef = useRef(null);
  // Throttle scatter brush point updates to once per frame while dragging
  const brushHighlightRafRef = useRef(null);
  
  // Expose clearBrushes method via ref
  useImperativeHandle(ref, () => ({
    clearBrushes: () => {
      const svg = d3.select(svgRef.current);
      
      // Clear all brush selections
      svg.select('.brush-x').call(d3.brushX().move, null);
      svg.select('.brush-y').call(d3.brushY().move, null);
      svg.select('.brush-scatter').call(d3.brush().move, null);
      
      // Reset all visual states
      svg.selectAll('circle.point')
        .attr('fill', 'var(--cmx-purple, #973DDA)')
        .attr('opacity', 0.7);
      svg.selectAll('rect.hist-bar-x, rect.hist-bar-y')
        .attr('fill', 'var(--cmx-purple, #973DDA)')
        .attr('opacity', 0.7);
    }
  }), []);

  // Draw chart
  useEffect(() => {
    if (!svgRef.current || !containerRef.current || !data || data.length === 0) return;

    const container = containerRef.current;
    const { width, height } = container.getBoundingClientRect();
    if (width === 0 || height === 0) return;

    // Layout constants
    const margin = { top: 28, right: 14, bottom: 48, left: 56 };
    const innerW = width - margin.left - margin.right;
    const innerH = height - margin.top - margin.bottom;
    
    const xHistH = innerH * 0.22;  // Top histogram height
    const yHistW = innerW * 0.22;  // Right histogram width
    const gap = 12;

    const layout = {
      xHist: { x: 0, y: 0, w: innerW - yHistW - gap, h: xHistH },
      scatter: { x: 0, y: xHistH + gap, w: innerW - yHistW - gap, h: innerH - xHistH - gap },
      yHist: { x: innerW - yHistW, y: xHistH + gap, w: yHistW, h: innerH - xHistH - gap },
    };

    // Clear previous content
    d3.select(svgRef.current).selectAll('*').remove();

    const svg = d3.select(svgRef.current)
      .attr('width', width)
      .attr('height', height);

    // Create groups
    const xHistGroup = svg.append('g')
      .attr('class', 'x-hist-group')
      .attr('transform', `translate(${margin.left + layout.xHist.x}, ${margin.top + layout.xHist.y})`);

    const scatterGroup = svg.append('g')
      .attr('class', 'scatter-group')
      .attr('transform', `translate(${margin.left + layout.scatter.x}, ${margin.top + layout.scatter.y})`);

    const yHistGroup = svg.append('g')
      .attr('class', 'y-hist-group')
      .attr('transform', `translate(${margin.left + layout.yHist.x}, ${margin.top + layout.yHist.y})`);

    // ===================== SHARED SCALES =====================
    // Original domains (full data range)
    const xDomainOriginal = [0.9, 3.1];
    const yMax = d3.max(data, d => d.txn_count) || 100;
    const yDomainOriginal = [0, yMax * 1.1];

    // Dynamic scales that will be updated when brushing
    const xScale = d3.scaleLinear()
      .domain(xDomainOriginal)
      .range([0, layout.scatter.w]);

    const yScale = d3.scaleLinear()
      .domain(yDomainOriginal)
      .range([layout.scatter.h, 0]);

    // Helper: Check if point is in brush extent
    const isPointInXBrush = (d, extent) => extent && d.avg_severity >= extent.min && d.avg_severity <= extent.max;
    const isPointInYBrush = (d, extent) => extent && d.txn_count >= extent.min && d.txn_count <= extent.max;
    const isPointInScatterBrush = (d, extent) => extent && 
      d.avg_severity >= extent.minX && d.avg_severity <= extent.maxX &&
      d.txn_count >= extent.minY && d.txn_count <= extent.maxY;

    // Store brush extents for cross-filtering
    let xBrushExtent = null;
    let yBrushExtent = null;
    let scatterBrushExtent = null;

    // Helper: Update scatter axes and points based on histogram brush
    const updateScatterView = () => {
      // Calculate new domains based on histogram brushes
      const newXDomain = xBrushExtent 
        ? [xBrushExtent.min, xBrushExtent.max] 
        : xDomainOriginal;
      const newYDomain = yBrushExtent 
        ? [yBrushExtent.min, yBrushExtent.max] 
        : yDomainOriginal;

      // Update scale domains
      xScale.domain(newXDomain);
      yScale.domain(newYDomain);

      // Animate axes update
      const t = d3.transition().duration(300);

      // Update X axis
      scatterGroup.select('.x-axis')
        .transition(t)
        .call(d3.axisBottom(xScale).ticks(5).tickFormat(d => d.toFixed(1)));

      // Update Y axis
      scatterGroup.select('.y-axis')
        .transition(t)
        .call(d3.axisLeft(yScale).ticks(5).tickFormat(d => d >= 1000 ? `${d/1000}k` : d));

      // Filter points to only those in histogram range
      const visibleData = data.filter(d => {
        const inX = !xBrushExtent || isPointInXBrush(d, xBrushExtent);
        const inY = !yBrushExtent || isPointInYBrush(d, yBrushExtent);
        return inX && inY;
      });

      // Update points with new positions
      const points = scatterGroup.selectAll('circle.point')
        .data(visibleData, d => d.name);

      // Exit old points
      points.exit()
        .transition(t)
        .attr('opacity', 0)
        .remove();

      // Enter new points
      points.enter()
        .append('circle')
        .attr('class', 'point')
        .attr('r', 4)
        .attr('fill', 'var(--cmx-purple, #973DDA)')
        .attr('opacity', 0)
        .attr('cx', d => xScale(d.avg_severity))
        .attr('cy', d => yScale(d.txn_count))
        .style('cursor', 'pointer')
        .transition(t)
        .attr('opacity', 0.7);

      // Update existing points
      points
        .transition(t)
        .attr('cx', d => xScale(d.avg_severity))
        .attr('cy', d => yScale(d.txn_count))
        .attr('fill', d => {
          if (!scatterBrushExtent) return 'var(--cmx-purple, #973DDA)';
          const inScatter = isPointInScatterBrush(d, scatterBrushExtent);
          return inScatter ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)';
        })
        .attr('opacity', d => {
          if (scatterBrushExtent) {
            const inScatter = isPointInScatterBrush(d, scatterBrushExtent);
            return inScatter ? 0.9 : 0.15;
          }
          return 0.7;
        });

      // Update crosshair position to stay within new domain
      const meanX = visibleData.length > 0 ? d3.mean(visibleData, d => d.avg_severity) : (newXDomain[0] + newXDomain[1]) / 2;
      const meanY = visibleData.length > 0 ? d3.mean(visibleData, d => d.txn_count) : (newYDomain[0] + newYDomain[1]) / 2;
      
      scatterGroup.select('.crosshair-x')
        .transition(t)
        .attr('x1', xScale(meanX))
        .attr('x2', xScale(meanX));
      scatterGroup.select('.crosshair-y')
        .transition(t)
        .attr('y1', yScale(meanY))
        .attr('y2', yScale(meanY));
    };

    // Helper: Update histogram bar highlights only (no axis changes)
    const updateHistogramHighlights = () => {
      // Update X histogram bars
      xHistGroup.selectAll('rect.hist-bar-x')
        .attr('fill', d => {
          if (!xBrushExtent) return 'var(--cmx-purple, #973DDA)';
          const barInBrush = d.x0 < xBrushExtent.max && d.x1 > xBrushExtent.min;
          return barInBrush ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)';
        })
        .attr('opacity', d => {
          if (!xBrushExtent) return 0.7;
          const barInBrush = d.x0 < xBrushExtent.max && d.x1 > xBrushExtent.min;
          return barInBrush ? 1 : 0.3;
        });

      // Update Y histogram bars
      yHistGroup.selectAll('rect.hist-bar-y')
        .attr('fill', d => {
          if (!yBrushExtent) return 'var(--cmx-purple, #973DDA)';
          const barInBrush = d.x0 < yBrushExtent.max && d.x1 > yBrushExtent.min;
          return barInBrush ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)';
        })
        .attr('opacity', d => {
          if (!yBrushExtent) return 0.7;
          const barInBrush = d.x0 < yBrushExtent.max && d.x1 > yBrushExtent.min;
          return barInBrush ? 1 : 0.3;
        });
    };

    // "Cleared" = parent passed all data (selectedEntities.length === data.length) → show all purple
    const hasSelectionForStyling = scatterBrushExtent || (selectedEntities?.length > 0 && selectedEntities.length < data.length);

    const isPointInSelection = (d) => {
      if (scatterBrushExtent) {
        return isPointInScatterBrush(d, scatterBrushExtent);
      }
      if (selectedEntities?.length > 0 && selectedEntities.length < data.length) {
        return selectedEntities.some(e => e === d || e.name === d.name);
      }
      return false;
    };

    const updateScatterBrushHighlights = () => {
      scatterGroup.selectAll('circle.point')
        .attr('fill', d => {
          if (!hasSelectionForStyling) return 'var(--cmx-purple, #973DDA)';
          const inSelection = isPointInSelection(d);
          return inSelection ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)';
        })
        .attr('opacity', d => {
          if (!hasSelectionForStyling) return 0.7;
          const inSelection = isPointInSelection(d);
          return inSelection ? 0.9 : 0.15;
        });
    };

    // Emit filtered data to parent
    const emitFilteredData = () => {
      const hasAnyBrush = xBrushExtent || yBrushExtent || scatterBrushExtent;
      if (!hasAnyBrush) {
        onBrush?.(data);
        return;
      }

      const filtered = data.filter(d => {
        const inX = !xBrushExtent || isPointInXBrush(d, xBrushExtent);
        const inY = !yBrushExtent || isPointInYBrush(d, yBrushExtent);
        const inScatter = !scatterBrushExtent || isPointInScatterBrush(d, scatterBrushExtent);
        return inX && inY && inScatter;
      });
      onBrush?.(filtered);
    };

    // ===================== TOP HISTOGRAM (X - Severity) =====================
    const xHistBins = d3.bin()
      .domain([0.9, 3.1])
      .thresholds(40)
      .value(d => d.avg_severity)(data);

    const xHistYScale = d3.scaleLinear()
      .domain([0, d3.max(xHistBins, d => d.length) || 1])
      .range([layout.xHist.h, 0]);

    // Bars
    xHistGroup.selectAll('rect.hist-bar-x')
      .data(xHistBins)
      .join('rect')
      .attr('class', 'hist-bar-x')
      .attr('x', d => xScale(d.x0))
      .attr('width', d => Math.max(0, xScale(d.x1) - xScale(d.x0) - 1))
      .attr('y', d => xHistYScale(d.length))
      .attr('height', d => layout.xHist.h - xHistYScale(d.length))
      .attr('fill', 'var(--cmx-purple, #973DDA)')
      .attr('opacity', 0.7);

    // ===================== BENCHMARK KDE CURVE (Orange) =====================
    // Only render if we have expected_avg_severity values
    const dataWithExpected = data.filter(d => d.expected_avg_severity != null);
    
    if (showBenchmarks && dataWithExpected.length > 5) {
      // Calculate KDE for expected average distribution
      const expectedValues = dataWithExpected.map(d => d.expected_avg_severity);
      
      // KDE bandwidth (Scott's rule)
      const stdDev = d3.deviation(expectedValues) || 0.3;
      const bandwidth = 1.06 * stdDev * Math.pow(expectedValues.length, -1/5);
      
      // KDE function
      const kde = (kernel, thresholds, data) => {
        return thresholds.map(t => [t, d3.mean(data, d => kernel(t - d))]);
      };
      
      const epanechnikov = (bandwidth) => {
        return x => {
          x = x / bandwidth;
          return Math.abs(x) <= 1 ? 0.75 * (1 - x * x) / bandwidth : 0;
        };
      };
      
      // Generate KDE values
      const kdeThresholds = d3.range(0.9, 3.1, 0.02);
      const density = kde(epanechnikov(bandwidth), kdeThresholds, expectedValues);
      
      // Scale KDE to fit within histogram area
      const kdeMax = d3.max(density, d => d[1]) || 1;
      const kdeYScale = d3.scaleLinear()
        .domain([0, kdeMax])
        .range([layout.xHist.h, 0]);
      
      // Draw KDE curve
      const kdeArea = d3.area()
        .x(d => xScale(d[0]))
        .y0(layout.xHist.h)
        .y1(d => kdeYScale(d[1]))
        .curve(d3.curveBasis);
      
      xHistGroup.append('path')
        .datum(density)
        .attr('class', 'kde-area')
        .attr('fill', 'var(--cmx-orange, #FE6E4E)')
        .attr('opacity', 0.15)
        .attr('d', kdeArea);
      
      const kdeLine = d3.line()
        .x(d => xScale(d[0]))
        .y(d => kdeYScale(d[1]))
        .curve(d3.curveBasis);
      
      xHistGroup.append('path')
        .datum(density)
        .attr('class', 'kde-line')
        .attr('fill', 'none')
        .attr('stroke', 'var(--cmx-orange, #FE6E4E)')
        .attr('stroke-width', 2)
        .attr('opacity', 0.9)
        .attr('d', kdeLine);
      
      // Add legend for the KDE curve
      xHistGroup.append('text')
        .attr('x', layout.xHist.w - 5)
        .attr('y', 12)
        .attr('text-anchor', 'end')
        .style('font-size', '9px')
        .style('fill', 'var(--cmx-orange, #FE6E4E)')
        .style('font-weight', '500')
        .text('CMS Benchmark');
    }

    // Anchor labels (Low / Medium / High)
    const anchors = [
      { x: 1, label: 'Low' },
      { x: 2, label: 'Medium' },
      { x: 3, label: 'High' }
    ];

    anchors.forEach(anchor => {
      xHistGroup.append('line')
        .attr('x1', xScale(anchor.x))
        .attr('x2', xScale(anchor.x))
        .attr('y1', 0)
        .attr('y2', layout.xHist.h)
        .attr('stroke', '#9aa0a6')
        .attr('stroke-dasharray', '3,3')
        .attr('opacity', 0.6);

      xHistGroup.append('text')
        .attr('x', xScale(anchor.x))
        .attr('y', -6)
        .attr('text-anchor', 'middle')
        .style('font-size', '10px')
        .style('fill', '#9aa0a6')
        .text(anchor.label);
    });

    // X-Hist Y axis
    xHistGroup.append('g')
      .call(d3.axisLeft(xHistYScale).ticks(3).tickFormat(d3.format('d')))
      .selectAll('text')
      .style('font-size', '9px');

    // X-Hist brush (use class 'brush-x' for gold styling)
    // Note: Use a fixed scale for brush inversion (not the dynamic xScale)
    const xHistScale = d3.scaleLinear()
      .domain(xDomainOriginal)
      .range([0, layout.xHist.w]);

    const xHistBrush = d3.brushX()
      .extent([[0, 0], [layout.xHist.w, layout.xHist.h]])
      .on('brush end', (event) => {
        if (!event.selection) {
          xBrushExtent = null;
        } else {
          const [x0, x1] = event.selection;
          xBrushExtent = { min: xHistScale.invert(x0), max: xHistScale.invert(x1) };
        }
        updateHistogramHighlights();
        if (event.type === 'end') {
          updateScatterView();
          // Histogram brushing is for filtering/zooming only, not selection
          // Don't call emitFilteredData() here
        }
      });

    xHistGroup.append('g')
      .attr('class', 'brush-x')
      .call(xHistBrush);

    // ===================== RIGHT HISTOGRAM (Y - Volume) =====================
    const yHistBins = d3.bin()
      .domain([0, yMax * 1.1])
      .thresholds(25)
      .value(d => d.txn_count)(data);

    const yHistXScale = d3.scaleLinear()
      .domain([0, d3.max(yHistBins, d => d.length) || 1])
      .range([0, layout.yHist.w]);

    // Bars (horizontal)
    yHistGroup.selectAll('rect.hist-bar-y')
      .data(yHistBins)
      .join('rect')
      .attr('class', 'hist-bar-y')
      .attr('x', 0)
      .attr('width', d => yHistXScale(d.length))
      .attr('y', d => yScale(d.x1))
      .attr('height', d => Math.max(0, yScale(d.x0) - yScale(d.x1) - 1))
      .attr('fill', 'var(--cmx-purple, #973DDA)')
      .attr('opacity', 0.7);

    // Y-Hist X axis
    yHistGroup.append('g')
      .attr('transform', `translate(0, ${layout.yHist.h})`)
      .call(d3.axisBottom(yHistXScale).ticks(3).tickFormat(d3.format('d')))
      .selectAll('text')
      .style('font-size', '9px');

    // Y-Hist Y axis (shared with scatter)
    yHistGroup.append('g')
      .call(d3.axisLeft(yScale).ticks(5).tickFormat(d => d >= 1000 ? `${d/1000}k` : d))
      .selectAll('text')
      .style('font-size', '9px');

    // Y-Hist brush (use class 'brush-y' for gold styling)
    // Note: Use a fixed scale for brush inversion (not the dynamic yScale)
    const yHistInvertScale = d3.scaleLinear()
      .domain(yDomainOriginal)
      .range([layout.yHist.h, 0]);

    const yHistBrush = d3.brushY()
      .extent([[0, 0], [layout.yHist.w, layout.yHist.h]])
      .on('brush end', (event) => {
        if (!event.selection) {
          yBrushExtent = null;
        } else {
          const [y0, y1] = event.selection;
          yBrushExtent = { min: yHistInvertScale.invert(y1), max: yHistInvertScale.invert(y0) };
        }
        updateHistogramHighlights();
        if (event.type === 'end') {
          updateScatterView();
          // Histogram brushing is for filtering/zooming only, not selection
          // Don't call emitFilteredData() here
        }
      });

    yHistGroup.append('g')
      .attr('class', 'brush-y')
      .call(yHistBrush);

    // ===================== SCATTER PLOT =====================
    // Axes (with classes for dynamic updates)
    scatterGroup.append('g')
      .attr('class', 'x-axis')
      .attr('transform', `translate(0, ${layout.scatter.h})`)
      .call(d3.axisBottom(xScale).tickValues([1, 1.5, 2, 2.5, 3]))
      .selectAll('text')
      .style('font-size', '10px');

    scatterGroup.append('g')
      .attr('class', 'y-axis')
      .call(d3.axisLeft(yScale).ticks(5).tickFormat(d => d >= 1000 ? `${d/1000}k` : d))
      .selectAll('text')
      .style('font-size', '10px');

    // Axis labels
    scatterGroup.append('text')
      .attr('x', layout.scatter.w / 2)
      .attr('y', layout.scatter.h + 36)
      .attr('text-anchor', 'middle')
      .style('font-size', '11px')
      .style('fill', '#6c757d')
      .text('Average E/M Level');

    scatterGroup.append('text')
      .attr('transform', `translate(-42, ${layout.scatter.h / 2}) rotate(-90)`)
      .attr('text-anchor', 'middle')
      .style('font-size', '11px')
      .style('fill', '#6c757d')
      .text('Case Volume');

    // ===================== CROSSHAIR (same style as benchmarks - orange dashed) =====================
    // The crosshair starts at mean positions and moves with cursor
    // Start at mean positions (like benchmarks)
    const meanX = data.length > 0 ? d3.mean(data, d => d.avg_severity) : 2;
    const meanY = data.length > 0 ? d3.mean(data, d => d.txn_count) : yMax / 2;
    
    const crosshairGroup = scatterGroup.append('g')
      .attr('class', 'crosshair');

    const crosshairX = crosshairGroup.append('line')
      .attr('class', 'crosshair-x')
      .attr('stroke', '#fd7e14')
      .attr('stroke-width', 1.5)
      .attr('stroke-dasharray', '4,4')
      .attr('opacity', 0.6)
      .attr('x1', xScale(meanX))
      .attr('x2', xScale(meanX))
      .attr('y1', 0)
      .attr('y2', layout.scatter.h);

    const crosshairY = crosshairGroup.append('line')
      .attr('class', 'crosshair-y')
      .attr('stroke', '#fd7e14')
      .attr('stroke-width', 1.5)
      .attr('stroke-dasharray', '4,4')
      .attr('opacity', 0.6)
      .attr('x1', 0)
      .attr('x2', layout.scatter.w)
      .attr('y1', yScale(meanY))
      .attr('y2', yScale(meanY));

    // Points - purple by default; selected (brush or click) = coral, others greyed out; "cleared" = all purple
    scatterGroup.selectAll('circle.point')
      .data(data)
      .join('circle')
      .attr('class', 'point')
      .attr('cx', d => xScale(d.avg_severity))
      .attr('cy', d => yScale(d.txn_count))
      .attr('r', 4)
      .attr('fill', d => (hasSelectionForStyling && isPointInSelection(d)) ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)')
      .attr('opacity', d => hasSelectionForStyling ? (isPointInSelection(d) ? 0.9 : 0.15) : 0.7)
      .style('cursor', 'pointer');

    // ===================== BENCHMARK ARROW INDICATOR =====================
    // Create arrow marker definition
    svg.append('defs')
      .append('marker')
      .attr('id', 'benchmark-arrow')
      .attr('viewBox', '0 -5 10 10')
      .attr('refX', 8)
      .attr('refY', 0)
      .attr('markerWidth', 6)
      .attr('markerHeight', 6)
      .attr('orient', 'auto')
      .append('path')
      .attr('d', 'M0,-4L10,0L0,4')
      .attr('fill', 'var(--cmx-orange, #FE6E4E)');

    // Arrow line (hidden by default, shown on hover)
    const benchmarkArrow = scatterGroup.append('g')
      .attr('class', 'benchmark-arrow')
      .style('display', 'none');
    
    benchmarkArrow.append('line')
      .attr('class', 'arrow-line')
      .attr('stroke', 'var(--cmx-orange, #FE6E4E)')
      .attr('stroke-width', 2)
      .attr('stroke-dasharray', '4,2')
      .attr('marker-end', 'url(#benchmark-arrow)');

    // Expected position indicator (small circle at target)
    benchmarkArrow.append('circle')
      .attr('class', 'expected-marker')
      .attr('r', 5)
      .attr('fill', 'none')
      .attr('stroke', 'var(--cmx-orange, #FE6E4E)')
      .attr('stroke-width', 2)
      .attr('stroke-dasharray', '2,2');

    // Scatter brush (use class 'brush-scatter' for gold styling)
    let isBrushing = false;
    // When we treat mousedown as point click we call move(null), which fires 'end' with no selection.
    // Skip emitFilteredData() in that case so we don't overwrite the single-point selection.
    let skipEmitOnBrushEnd = false;

    const scatterBrush = d3.brush()
      .extent([[0, 0], [layout.scatter.w, layout.scatter.h]])
      .on('start', (event) => {
        // If click is on a point (within threshold), treat as point click and cancel brush
        const [mx, my] = d3.pointer(event.sourceEvent, scatterGroup.node());
        let closestPoint = null;
        let closestDist = 20;
        for (let i = 0; i < data.length; i++) {
          const d = data[i];
          const inX = !xBrushExtent || isPointInXBrush(d, xBrushExtent);
          const inY = !yBrushExtent || isPointInYBrush(d, yBrushExtent);
          if (!inX || !inY) continue;
          const px = xScale(d.avg_severity);
          const py = yScale(d.txn_count);
          const dist = Math.sqrt((mx - px) ** 2 + (my - py) ** 2);
          if (dist < closestDist) {
            closestDist = dist;
            closestPoint = d;
          }
        }
        if (closestPoint && onClick) {
          skipEmitOnBrushEnd = true;
          onClick(closestPoint);
          scatterBrush.move(brushG, null);
          return;
        }
        isBrushing = true;
        crosshairGroup.style('display', 'none');
      })
      .on('brush end', (event) => {
        if (!event.selection) {
          scatterBrushExtent = null;
          isBrushing = false;
          crosshairGroup.style('display', null);
        } else {
          const [[x0, y0], [x1, y1]] = event.selection;
          scatterBrushExtent = {
            minX: xScale.invert(x0),
            maxX: xScale.invert(x1),
            minY: yScale.invert(y1),
            maxY: yScale.invert(y0),
          };
        }
        if (event.type === 'brush') {
          if (brushHighlightRafRef.current != null) cancelAnimationFrame(brushHighlightRafRef.current);
          brushHighlightRafRef.current = requestAnimationFrame(() => {
            brushHighlightRafRef.current = null;
            updateScatterBrushHighlights();
          });
        } else {
          if (brushHighlightRafRef.current != null) {
            cancelAnimationFrame(brushHighlightRafRef.current);
            brushHighlightRafRef.current = null;
          }
          // When skipEmitOnBrushEnd is true we just did a point click: selection is in React state.
          // Don't call updateScatterBrushHighlights() here — it closes over stale selectedEntities ([])
          // and would paint all circles purple. The selection-style effect will run after re-render.
          if (!skipEmitOnBrushEnd) {
            updateScatterBrushHighlights();
          }
          if (!skipEmitOnBrushEnd) {
            emitFilteredData();
          }
          skipEmitOnBrushEnd = false;
          if (!event.selection) isBrushing = false;
        }
      });

    const brushG = scatterGroup.append('g')
      .attr('class', 'brush-scatter')
      .call(scatterBrush);

    // ===================== MOUSE TRACKING ON BRUSH OVERLAY =====================
    // Use the brush overlay for mouse tracking (no separate overlay needed)
    brushG.select('.overlay')
      .on('mouseenter.crosshair', () => {
        if (!isBrushing && !scatterBrushExtent) {
          crosshairGroup.style('display', null);
        }
      })
      .on('mouseleave.crosshair', () => {
        if (hoverRafRef.current != null) {
          cancelAnimationFrame(hoverRafRef.current);
          hoverRafRef.current = null;
        }
        const last = lastHighlightedRef.current;
        lastHighlightedRef.current = null;
        // Reset crosshair to mean positions
        crosshairX
          .attr('x1', xScale(meanX))
          .attr('x2', xScale(meanX));
        crosshairY
          .attr('y1', yScale(meanY))
          .attr('y2', yScale(meanY));
        
        // Reset point highlights (only the one we had highlighted, if any)
        if (last) {
          scatterGroup.selectAll('circle.point').filter(d => d === last)
            .attr('r', 4)
            .attr('stroke', 'none');
        }
        
        // Hide benchmark arrow
        benchmarkArrow.style('display', 'none');
        
        onHover?.(null);
      })
      .on('mousemove.crosshair', function(event) {
        // Don't track if brushing or brush is active
        if (isBrushing || scatterBrushExtent) return;
        
        const [mx, my] = d3.pointer(event);
        
        // Update crosshair position immediately (cheap, no layout)
        crosshairX.attr('x1', mx).attr('x2', mx);
        crosshairY.attr('y1', my).attr('y2', my);

        // Throttle heavy work to once per frame
        if (hoverRafRef.current != null) cancelAnimationFrame(hoverRafRef.current);
        hoverRafRef.current = requestAnimationFrame(() => {
          hoverRafRef.current = null;
          // Find closest point (only over visible data)
          let closestPoint = null;
          let closestDist = 20;
          for (let i = 0; i < data.length; i++) {
            const d = data[i];
            const inX = !xBrushExtent || isPointInXBrush(d, xBrushExtent);
            const inY = !yBrushExtent || isPointInYBrush(d, yBrushExtent);
            if (!inX || !inY) continue;
            const px = xScale(d.avg_severity);
            const py = yScale(d.txn_count);
            const dist = Math.sqrt((mx - px) ** 2 + (my - py) ** 2);
            if (dist < closestDist) {
              closestDist = dist;
              closestPoint = d;
            }
          }

          const previous = lastHighlightedRef.current;
          // Only update the two circles that changed: reset previous, highlight new
          if (previous) {
            scatterGroup.selectAll('circle.point').filter(d => d === previous)
              .attr('r', 4)
              .attr('stroke', 'none');
          }
          if (closestPoint) {
            scatterGroup.selectAll('circle.point').filter(d => d === closestPoint)
              .attr('r', 6)
              .attr('stroke', '#fd7e14')
              .attr('stroke-width', 2.5);
          }
          lastHighlightedRef.current = closestPoint;

          // Benchmark arrow (only when we have a closest point with expected)
          if (closestPoint && showBenchmarks && closestPoint.expected_avg_severity != null) {
            const actualX = xScale(closestPoint.avg_severity);
            const expectedX = xScale(closestPoint.expected_avg_severity);
            const py = yScale(closestPoint.txn_count);
            const delta = Math.abs(closestPoint.avg_severity - closestPoint.expected_avg_severity);
            if (delta > 0.02) {
              benchmarkArrow.style('display', null);
              benchmarkArrow.select('.arrow-line')
                .attr('x1', actualX).attr('y1', py)
                .attr('x2', expectedX).attr('y2', py);
              benchmarkArrow.select('.expected-marker')
                .attr('cx', expectedX).attr('cy', py);
            } else {
              benchmarkArrow.style('display', 'none');
            }
          } else {
            benchmarkArrow.style('display', 'none');
          }

          // Only notify parent when hover target actually changed (fewer React re-renders)
          if (closestPoint !== previous) {
            onHover?.(closestPoint);
          }
        });
      });

  }, [data, onBrush, onClick, onHover, groupBy]);

  // Update circle fill/opacity when selection changes (e.g. click or deselect) without redrawing the chart
  useEffect(() => {
    if (!svgRef.current || !data || data.length === 0) return;
    const hasSelection = selectedEntities && selectedEntities.length > 0 && selectedEntities.length < data.length;
    const selectedNames = new Set((selectedEntities || []).map(e => e?.name).filter(Boolean));
    const updateStyles = () => {
      const svg = d3.select(svgRef.current);
      const scatterGroup = svg.select('.scatter-group');
      if (scatterGroup.empty()) return;
      const circles = scatterGroup.selectAll('circle.point');
      if (circles.empty()) return;
      circles
        .attr('fill', d => {
          if (!hasSelection) return 'var(--cmx-purple, #973DDA)';
          const inSelection = selectedNames.has(d?.name) || (selectedEntities || []).some(e => e === d);
          return inSelection ? 'var(--cmx-coral, #FE6E4E)' : 'var(--cmx-purple, #973DDA)';
        })
        .attr('opacity', d => {
          if (!hasSelection) return 0.7;
          const inSelection = selectedNames.has(d?.name) || (selectedEntities || []).some(e => e === d);
          return inSelection ? 0.9 : 0.15;
        });
    };
    // Defer so DOM is ready after React commit (fixes click selection not painting)
    const rafId = requestAnimationFrame(updateStyles);
    return () => cancelAnimationFrame(rafId);
  }, [data, selectedEntities]);

  // Handle resize
  useEffect(() => {
    if (!containerRef.current) return;

    const resizeObserver = new ResizeObserver(() => {
      // Triggers redraw via data dependency
    });

    resizeObserver.observe(containerRef.current);
    return () => resizeObserver.disconnect();
  }, []);

  // Empty state
  if (!data || data.length === 0) {
    return (
      <div className="d-flex align-items-center justify-content-center h-100">
        <div className="text-center text-muted">
          <i className="bi bi-scatter-chart d-block mb-2" style={{ fontSize: '2rem', opacity: 0.4 }}></i>
          <div>No data available</div>
        </div>
      </div>
    );
  }

  return (
    <div ref={containerRef} className="w-100 h-100" style={{ position: 'relative' }}>
      <svg ref={svgRef} style={{ width: '100%', height: '100%' }} />
    </div>
  );
});

EMScatterChart.displayName = 'EMScatterChart';

export default EMScatterChart;
