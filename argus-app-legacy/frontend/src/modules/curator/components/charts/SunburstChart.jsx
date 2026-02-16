/**
 * Sunburst Chart Component (Observable-style)
 * 
 * Based on: https://observablehq.com/@d3/zoomable-sunburst
 * 
 * Features:
 * - Only 2 rings visible at a time (like stacked donuts)
 * - Full arc width (no sunbeam narrowing effect)
 * - Smooth zoom transitions
 * - Left-click to drill down
 * - Click center to drill up
 * - Right-click for context menu
 * - Labels on arcs
 */
import React, { useRef, useEffect, useState, useCallback } from 'react';
import * as d3 from 'd3';

// CMX color palette
const COLORS = [
  '#9D3BE7', // CMX purple
  '#6366f1', // indigo
  '#10b981', // emerald
  '#f59e0b', // amber
  '#ef4444', // red
  '#06b6d4', // cyan
  '#f97316', // orange
  '#84cc16', // lime
  '#ec4899', // pink
  '#14b8a6', // teal
];

export default function SunburstChart({
  displayData,
  onDrillDown,
  onDrillUp,
  onContextMenu,
  selectedSegment, // Right-clicked segment
  onHover, // Callback when hovering a segment: (segment | null) => void
}) {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  const [dimensions, setDimensions] = useState({ width: 0, height: 0 });
  const [hoveredSegment, setHoveredSegment] = useState(null);
  const isZoomingRef = useRef(false); // Flag to skip highlighting during zoom
  
  // Store D3 state in refs so they persist across renders
  const d3StateRef = useRef({
    root: null,
    path: null,
    label: null,
    parent: null,
    centerText: null,
    arc: null,
    radius: 0,
    format: d3.format(',d'),
  });
  
  // Store callbacks in refs to avoid re-renders
  const callbacksRef = useRef({ onDrillDown, onDrillUp, onContextMenu, onHover });
  useEffect(() => {
    callbacksRef.current = { onDrillDown, onDrillUp, onContextMenu, onHover };
  }, [onDrillDown, onDrillUp, onContextMenu, onHover]);
  
  // Handle resize
  useEffect(() => {
    if (!containerRef.current) return;
    
    const resizeObserver = new ResizeObserver(entries => {
      for (const entry of entries) {
        const { width, height } = entry.contentRect;
        setDimensions({ width, height });
      }
    });
    
    resizeObserver.observe(containerRef.current);
    return () => resizeObserver.disconnect();
  }, []);
  
  // Visibility functions
  const arcVisible = useCallback((d) => {
    return d.y1 <= 3 && d.y0 >= 1 && d.x1 > d.x0;
  }, []);
  
  const labelVisible = useCallback((d) => {
    return d.y1 <= 3 && d.y0 >= 1 && (d.y1 - d.y0) * (d.x1 - d.x0) > 0.03;
  }, []);
  
  // Main D3 render - ONLY runs when displayData or dimensions change
  useEffect(() => {
    if (!svgRef.current || !displayData || dimensions.width === 0 || dimensions.height === 0) {
      return;
    }
    
    if (!displayData.children || displayData.children.length === 0) {
      d3.select(svgRef.current).selectAll('*').remove();
      d3StateRef.current = { ...d3StateRef.current, root: null, path: null };
      return;
    }
    
    console.log('%c🎨 RENDER SUNBURST', 'color: #9D3BE7; font-weight: bold', {
      childCount: displayData.children.length,
      dimensions,
    });
    
    const { width, height } = dimensions;
    const size = Math.min(width, height);
    const radius = size / 6;
    const format = d3.format(',d');
    
    // Color scale
    const color = d3.scaleOrdinal()
      .domain(displayData.children.map(d => d.name))
      .range(COLORS);
    
    // Build hierarchy
    const hierarchy = d3.hierarchy(displayData)
      .sum(d => d.value || 0)
      .sort((a, b) => b.value - a.value);
    
    // Partition layout
    const root = d3.partition()
      .size([2 * Math.PI, hierarchy.height + 1])
      (hierarchy);
    
    // Store initial positions AND unique path ID for each node
    root.each(d => {
      d.current = { x0: d.x0, x1: d.x1, y0: d.y0, y1: d.y1 };
      // Create unique path ID: "root > HealthSystem > ServiceLine > ..."
      d.pathId = d.ancestors().reverse().map(n => n.data.name).join(' > ');
    });
    
    // Arc generator
    const arc = d3.arc()
      .startAngle(d => d.x0)
      .endAngle(d => d.x1)
      .padAngle(d => Math.min((d.x1 - d.x0) / 2, 0.005))
      .padRadius(radius * 1.5)
      .innerRadius(d => d.y0 * radius)
      .outerRadius(d => Math.max(d.y0 * radius, d.y1 * radius - 1));
    
    const labelTransform = (d) => {
      const x = (d.x0 + d.x1) / 2 * 180 / Math.PI;
      const y = (d.y0 + d.y1) / 2 * radius;
      return `rotate(${x - 90}) translate(${y},0) rotate(${x < 180 ? 0 : 180})`;
    };
    
    const getColor = (d) => {
      let node = d;
      while (node.depth > 1) node = node.parent;
      return color(node.data.name);
    };
    
    const truncateLabel = (text, maxLen) => {
      if (!text) return '';
      const str = String(text);
      return str.length > maxLen ? str.substring(0, maxLen - 1) + '…' : str;
    };
    
    const findAncestorValue = (node, column) => {
      let current = node;
      while (current) {
        if (current.data.column === column) return current.data.name;
        current = current.parent;
      }
      return null;
    };
    
    // Build full path from node to root (for sampling conditions)
    const buildAncestorPath = (node) => {
      const path = [];
      let current = node;
      while (current && current.data.column) {
        path.unshift({
          column: current.data.column,
          value: current.data.name,
        });
        current = current.parent;
      }
      return path;
    };
    
    // Clear and setup SVG
    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();
    
    svg
      .attr('width', width)
      .attr('height', height)
      .attr('viewBox', [-size / 2, -size / 2, size, size])
      .style('font', '10px sans-serif');
    
    // Draw arcs
    const path = svg.append('g')
      .attr('class', 'arcs')
      .selectAll('path')
      .data(root.descendants().slice(1))
      .join('path')
      .attr('fill', d => getColor(d))
      .attr('fill-opacity', d => arcVisible(d.current) ? (d.children ? 0.7 : 0.5) : 0)
      .attr('pointer-events', d => arcVisible(d.current) ? 'auto' : 'none')
      .attr('d', d => arc(d.current))
      .style('cursor', 'pointer')
      .on('click', function(event, d) {
        event.stopPropagation();
        console.log('%c🖱️ CLICKED', 'color: #9D3BE7; font-weight: bold', d.data.name);
        // Set zooming flag to prevent highlighting effect from interfering
        isZoomingRef.current = true;
        // Clear hover state before drilling
        setHoveredSegment(null);
        callbacksRef.current.onHover?.(null);
        handleClick(event, d);
      })
      .on('contextmenu', function(event, d) {
        event.preventDefault();
        event.stopPropagation();
        
        // Build full path from ancestors (for sampling conditions)
        const ancestorPath = buildAncestorPath(d);
        console.log('%c🖱️ RIGHT CLICK', 'color: #f59e0b; font-weight: bold', {
          name: d.data.name,
          pathId: d.pathId,
          ancestorPath,
        });
        
        // Get the segment color from the stored getColor function
        const segmentColor = d3StateRef.current.getColor?.(d) || '#9D3BE7';
        
        callbacksRef.current.onContextMenu?.({
          column: d.data.column,
          value: d.data.name,
          pathId: d.pathId,
          count: d.value,
          previewUciList: d.data.previewUciList || [],
          depth: d.depth,
          color: segmentColor, // Pass the segment color
          // Full path from root to this node (for building filters)
          ancestorPath,
          // Legacy: specific column values
          health_system_code: findAncestorValue(d, 'health_system_code'),
          service_line: findAncestorValue(d, 'service_line'),
          automation_category: findAncestorValue(d, 'automation_category'),
        }, { x: event.clientX, y: event.clientY });
      })
      .on('mouseenter', function(event, d) {
        // Build hover segment info
        const hoverInfo = {
          column: d.data.column,
          value: d.data.name,
          pathId: d.pathId,
          count: d.value,
          depth: d.depth,
          // Next level in hierarchy (if any children)
          nextLevel: d.children?.[0]?.data?.column || null,
          health_system_code: findAncestorValue(d, 'health_system_code'),
          service_line: findAncestorValue(d, 'service_line'),
          automation_category: findAncestorValue(d, 'automation_category'),
        };
        setHoveredSegment(hoverInfo);
        callbacksRef.current.onHover?.(hoverInfo);
        
        // Update center text to show hovered segment info
        const state = d3StateRef.current;
        if (state.centerText) {
          state.centerText.select('.case-count')
            .text(format(d.value));
        }
      })
      .on('mouseleave', function(event, d) {
        setHoveredSegment(null);
        callbacksRef.current.onHover?.(null);
        
        // Restore center text to root/current focus
        const state = d3StateRef.current;
        if (state.centerText && state.root) {
          const currentDatum = state.parent?.datum?.() || state.root;
          state.centerText.select('.case-count')
            .text(format(currentDatum.value));
        }
      });
    
    // Remove default tooltips - we're using hover now
    // path.append('title')
    //   .text(d => `${d.ancestors().map(d => d.data.name).reverse().slice(1).join(' → ')}\n${format(d.value)} cases`);
    
    // Labels
    const label = svg.append('g')
      .attr('class', 'labels')
      .attr('pointer-events', 'none')
      .attr('text-anchor', 'middle')
      .style('user-select', 'none')
      .selectAll('text')
      .data(root.descendants().slice(1))
      .join('text')
      .attr('dy', '0.35em')
      .attr('fill', '#333')
      .attr('fill-opacity', d => +labelVisible(d.current))
      .attr('transform', d => labelTransform(d.current))
      .text(d => truncateLabel(d.data.name, 12));
    
    // Center circle
    const parent = svg.append('circle')
      .attr('class', 'center')
      .datum(root)
      .attr('r', radius)
      .attr('fill', '#f8f9fa')
      .attr('stroke', '#dee2e6')
      .attr('stroke-width', 1)
      .attr('pointer-events', 'all')
      .style('cursor', 'pointer')
      .on('click', function(event) {
        const p = d3.select(this).datum();
        console.log('%c🖱️ CENTER CLICKED', 'color: #10b981; font-weight: bold', p.data.name);
        handleClick(event, p);
      });
    
    // Center text
    const centerText = svg.append('g')
      .attr('class', 'center-text')
      .attr('pointer-events', 'none')
      .attr('text-anchor', 'middle');
    
    centerText.append('text')
      .attr('class', 'case-count')
      .attr('dy', '-0.3em')
      .style('font-size', '16px')
      .style('font-weight', '600')
      .style('fill', '#333')
      .text(format(root.value));
    
    centerText.append('text')
      .attr('dy', '1em')
      .style('font-size', '10px')
      .style('fill', '#6c757d')
      .text('cases');
    
    centerText.append('text')
      .attr('class', 'back-hint')
      .attr('dy', '2.5em')
      .style('font-size', '9px')
      .style('font-style', 'italic')
      .style('fill', '#6c757d')
      .style('opacity', 0)
      .text('click to go back');
    
    // Store references
    d3StateRef.current = {
      root,
      path,
      label,
      parent,
      centerText,
      arc,
      radius,
      format,
      labelTransform,
      getColor, // Store color function for drilling
    };
    
    // Click handler function - uses refs for stable access
    function handleClick(event, p) {
      const state = d3StateRef.current;
      if (!state.root || !state.path) return;
      
      const { root, path, label, parent, centerText, arc, format, labelTransform } = state;
      
      console.log('%c🔄 ZOOM', 'color: #10b981; font-weight: bold', {
        to: p.data.name,
        depth: p.depth,
        hasParent: !!p.parent,
      });
      
      // Update parent datum for drill-up
      parent.datum(p.parent || root);
      
      // Update center text
      centerText.select('.case-count')
        .transition().duration(300)
        .text(format(p.value));
      
      centerText.select('.back-hint')
        .transition().duration(300)
        .style('opacity', p.parent ? 1 : 0);
      
      // Calculate target positions
      root.each(d => {
        d.target = {
          x0: Math.max(0, Math.min(1, (d.x0 - p.x0) / (p.x1 - p.x0))) * 2 * Math.PI,
          x1: Math.max(0, Math.min(1, (d.x1 - p.x0) / (p.x1 - p.x0))) * 2 * Math.PI,
          y0: Math.max(0, d.y0 - p.depth),
          y1: Math.max(0, d.y1 - p.depth),
        };
      });
      
      const visibleAfter = root.descendants().filter(d => arcVisible(d.target));
      console.log('%c📊 Transition', 'color: #6366f1', {
        visibleArcs: visibleAfter.length,
        samples: visibleAfter.slice(0, 3).map(d => ({ name: d.data.name, y0: d.target.y0, y1: d.target.y1 })),
      });
      
      const duration = event?.altKey ? 2500 : 500;
      
      // Interrupt any highlight transitions before zooming
      path.interrupt('highlight');
      
      const t = svg.transition('zoom').duration(duration);
      
      // Transition arcs
      path.transition(t)
        .tween('data', d => {
          const i = d3.interpolate(d.current, d.target);
          return t => { d.current = i(t); };
        })
        .filter(function(d) {
          return +this.getAttribute('fill-opacity') || arcVisible(d.target);
        })
        .attr('fill-opacity', d => arcVisible(d.target) ? (d.children ? 0.7 : 0.5) : 0)
        .attr('pointer-events', d => arcVisible(d.target) ? 'auto' : 'none')
        .attrTween('d', d => () => arc(d.current))
        .on('end', function() {
          // Clear zooming flag after transition completes (only once)
          isZoomingRef.current = false;
        });
      
      // Transition labels
      label.filter(function(d) {
        return +this.getAttribute('fill-opacity') || labelVisible(d.target);
      }).transition(t)
        .attr('fill-opacity', d => +labelVisible(d.target))
        .attrTween('transform', d => () => labelTransform(d.current));
      
      // Notify parent of drill action with full ancestor path
      if (p !== root && p.depth > 0) {
        // Build the full path from root to clicked segment (excluding root)
        const ancestors = p.ancestors().reverse().slice(1); // Remove root
        const drillPath = ancestors.map(node => ({
          column: node.data.column,
          value: node.data.name,
          color: state.getColor?.(node) || '#9D3BE7',
        }));
        callbacksRef.current.onDrillDown?.(drillPath);
      } else if (p === root || p.depth === 0) {
        callbacksRef.current.onDrillUp?.();
      }
    }
    
  }, [displayData, dimensions, arcVisible, labelVisible]);
  
  // Handle highlighting with 3 levels: normal, hover, right-click
  // Priority: right-click > hover > normal
  // Only affects VISIBLE segments (arcVisible), uses unique pathId for matching
  // SKIP during zoom transitions to prevent visual glitches
  useEffect(() => {
    const { path } = d3StateRef.current;
    if (!path) return;
    
    // Skip highlighting while zoom transition is in progress
    if (isZoomingRef.current) return;
    
    // Helper to check if arc is currently visible
    const isCurrentlyVisible = (d) => {
      if (!d || !d.current) return false;
      return d.current.y1 <= 3 && d.current.y0 >= 1 && d.current.x1 > d.current.x0;
    };
    
    // Opacity levels:
    // Normal: parent=0.7, leaf=0.5
    // Hover: hovered=0.85, others=0.35
    // Right-click: selected=0.95, others=0.15
    
    const getOpacity = (d) => {
      if (!d || !d.current) return 0;
      if (!isCurrentlyVisible(d)) return 0; // Hidden segments stay hidden
      
      const normalOpacity = d.children ? 0.7 : 0.5;
      
      // Right-click takes priority
      if (selectedSegment?.pathId) {
        const isSelected = d.pathId === selectedSegment.pathId;
        return isSelected ? 0.95 : 0.15;
      }
      
      // Hover is second priority
      if (hoveredSegment?.pathId) {
        const isHovered = d.pathId === hoveredSegment.pathId;
        return isHovered ? 0.85 : 0.35;
      }
      
      // Normal state
      return normalOpacity;
    };
    
    // Use named transition to avoid conflicts with zoom transition
    path.transition('highlight').duration(150)
      .attr('fill-opacity', getOpacity);
      
  }, [selectedSegment, hoveredSegment]);
  
  // Empty state
  if (!displayData || !displayData.children || displayData.children.length === 0) {
    return (
      <div className="d-flex align-items-center justify-content-center h-100 text-muted">
        <div className="text-center">
          <div className="mb-2">No data to display</div>
          <small>Build a hierarchy to explore</small>
        </div>
      </div>
    );
  }
  
  return (
    <div ref={containerRef} className="w-100 h-100 position-relative">
      <svg ref={svgRef} className="w-100 h-100" />
    </div>
  );
}
