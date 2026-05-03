import React, { useRef, useEffect, useMemo } from 'react';
import * as d3 from 'd3';

/**
 * TimelineBrush - A 6-month overview timeline with stacked bar charts and draggable brush
 * 
 * Features:
 * - Shows ~6 months of days as stacked bar charts
 * - Each bar shows 24 hours, colored by sphere
 * - D3 brush for selecting visible days (3-14 day range)
 * - Snaps to full days
 * - Controls the main calendar view
 */
const TimelineBrush = ({
  items = [], // Events and tasks with dates
  scopes = [], // Scopes for color mapping
  spheres = [], // Spheres for color mapping
  getScopeColor, // Function to get scope color
  visibleDays = 7, // Number of days currently visible
  dayOffset = 0, // Current offset from today
  onBrushChange, // Callback when brush selection changes: (startOffset, numDays) => void
  startDate: propStartDate, // Optional: timeline start date
  endDate: propEndDate, // Optional: timeline end date
  height = 160,
}) => {
  const svgRef = useRef(null);
  const brushRef = useRef(null);
  
  // Default sphere colors if none provided
  const defaultColors = [
    '#3b82f6', '#10b981', '#f59e0b', '#ef4444', '#8b5cf6', 
    '#ec4899', '#06b6d4', '#84cc16', '#f97316', '#6366f1'
  ];
  
  // Calculate the timeline range - use props if provided, else default to 3 months back/forward
  const { startDate, endDate, totalDays, today } = useMemo(() => {
    const now = new Date();
    now.setHours(0, 0, 0, 0);
    
    let start, end;
    
    if (propStartDate && propEndDate) {
      start = new Date(propStartDate);
      start.setHours(0, 0, 0, 0);
      end = new Date(propEndDate);
      end.setHours(0, 0, 0, 0);
    } else {
      start = new Date(now);
      start.setMonth(start.getMonth() - 3);
      start.setDate(1);
      
      end = new Date(now);
      end.setMonth(end.getMonth() + 3);
      end.setDate(0);
      end.setMonth(end.getMonth() + 1);
    }
    
    const days = Math.ceil((end - start) / (1000 * 60 * 60 * 24));
    
    return { startDate: start, endDate: end, totalDays: days, today: now };
  }, [propStartDate, propEndDate]);
  
  // Build time blocks per day with sphere colors
  const timeBlocksByDay = useMemo(() => {
    const blocksByDay = {};
    
    items.forEach(item => {
      // Get start time
      const startTime = item.start || item.scheduledStart;
      if (!startTime) return;
      
      const startDate = new Date(startTime);
      const dateStr = startDate.toDateString();
      
      // Get end time or estimate duration
      let endTime = item.end || item.scheduledEnd;
      if (!endTime) {
        // Estimate 1 hour or use estimatedMinutes
        const duration = item.estimatedMinutes || 60;
        endTime = new Date(startDate.getTime() + duration * 60 * 1000);
      } else {
        endTime = new Date(endTime);
      }
      
      // Calculate start hour within the day
      const startHour = startDate.getHours() + startDate.getMinutes() / 60;
      
      // Calculate duration using full timestamps (handles multi-day spans correctly)
      const durationMs = endTime.getTime() - startDate.getTime();
      let durationHours = durationMs / (1000 * 60 * 60);
      
      // Sanity checks
      if (durationHours <= 0 || isNaN(durationHours)) {
        durationHours = 1; // Default to 1 hour if invalid
      }
      
      // Cap duration to remaining hours in the day (don't overflow past midnight in visualization)
      const remainingHoursInDay = 24 - startHour;
      const duration = Math.min(Math.max(0.25, durationHours), remainingHoursInDay);
      
      // Get color from scope
      const scopeId = item.scopeId || item.scope_id;
      let color = '#94a3b8'; // Default gray
      
      if (scopeId && scopes.length > 0) {
        const scope = scopes.find(s => s.id === scopeId || s.scope_id === scopeId);
        if (scope) {
          // Use getScopeColor if available, otherwise fall back to scope.color
          if (getScopeColor) {
            color = getScopeColor(scope) || scope.color || defaultColors[scopes.indexOf(scope) % defaultColors.length];
          } else {
            color = scope.color || defaultColors[scopes.indexOf(scope) % defaultColors.length];
          }
        }
      }
      
      if (!blocksByDay[dateStr]) {
        blocksByDay[dateStr] = [];
      }
      
      blocksByDay[dateStr].push({
        startHour,
        duration,
        color,
        title: item.title,
      });
    });
    
    return blocksByDay;
  }, [items, scopes, getScopeColor]);
  
  // Generate array of all days in range
  const days = useMemo(() => {
    const result = [];
    const current = new Date(startDate);
    
    while (current <= endDate) {
      result.push(new Date(current));
      current.setDate(current.getDate() + 1);
    }
    
    return result;
  }, [startDate, endDate]);
  
  // D3 rendering
  useEffect(() => {
    if (!svgRef.current) return;
    
    const svg = d3.select(svgRef.current);
    const margin = { top: 20, right: 20, bottom: 20, left: 20 };
    const width = svgRef.current.clientWidth - margin.left - margin.right;
    const innerHeight = height - margin.top - margin.bottom;
    
    // Clear previous content
    svg.selectAll('*').remove();
    
    // Create main group
    const g = svg.append('g')
      .attr('transform', `translate(${margin.left},${margin.top})`);
    
    // X scale - maps dates to pixels
    const xScale = d3.scaleTime()
      .domain([startDate, endDate])
      .range([0, width]);
    
    // Y scale - maps hours (0-24) to pixels (inverted so 0 is at top)
    const yScale = d3.scaleLinear()
      .domain([0, 24])
      .range([0, innerHeight]);
    
    // Day width
    const dayWidth = width / totalDays;
    const barWidth = Math.max(1, dayWidth - 1);
    
    // Draw stacked bars for each day
    const barsGroup = g.append('g').attr('class', 'day-bars');
    
    days.forEach((day) => {
      const dateStr = day.toDateString();
      const x = xScale(day);
      const isToday = day.toDateString() === today.toDateString();
      const isPast = day < today;
      
      // Background bar (full 24 hours)
      barsGroup.append('rect')
        .attr('x', x)
        .attr('y', 0)
        .attr('width', barWidth)
        .attr('height', innerHeight)
        .attr('fill', isPast ? '#f8f9fa' : '#f1f5f9')
        .attr('rx', 1);
      
      // Draw time blocks for this day
      const blocks = timeBlocksByDay[dateStr] || [];
      blocks.forEach(block => {
        const y = yScale(block.startHour);
        const blockHeight = yScale(block.duration);
        
        barsGroup.append('rect')
          .attr('x', x)
          .attr('y', y)
          .attr('width', barWidth)
          .attr('height', Math.max(2, blockHeight))
          .attr('fill', block.color)
          .attr('opacity', isPast ? 0.5 : 0.85)
          .attr('rx', 1);
      });
      
      // Today marker - red border
      if (isToday) {
        barsGroup.append('rect')
          .attr('x', x - 1)
          .attr('y', -1)
          .attr('width', barWidth + 2)
          .attr('height', innerHeight + 2)
          .attr('fill', 'none')
          .attr('stroke', '#ef4444')
          .attr('stroke-width', 2)
          .attr('rx', 2);
      }
    });
    
    // Hour guidelines (6am, 12pm, 6pm)
    const hourLines = g.append('g').attr('class', 'hour-lines');
    [6, 12, 18].forEach(hour => {
      const y = yScale(hour);
      hourLines.append('line')
        .attr('x1', 0)
        .attr('x2', width)
        .attr('y1', y)
        .attr('y2', y)
        .attr('stroke', '#e5e7eb')
        .attr('stroke-width', 0.5)
        .attr('stroke-dasharray', '2,4');
    });
    
    // Month labels
    const months = d3.timeMonths(startDate, endDate);
    const monthGroup = g.append('g').attr('class', 'month-labels');
    
    months.forEach(month => {
      const x = xScale(month);
      const label = d3.timeFormat('%b')(month);
      
      // Month separator line
      monthGroup.append('line')
        .attr('x1', x)
        .attr('y1', 0)
        .attr('x2', x)
        .attr('y2', innerHeight)
        .attr('stroke', '#d1d5db')
        .attr('stroke-width', 1);
      
      // Month label
      monthGroup.append('text')
        .attr('x', x + 4)
        .attr('y', -6)
        .attr('fill', '#6b7280')
        .attr('font-size', '10px')
        .attr('font-weight', '500')
        .text(label);
    });
    
    // Calculate brush extent based on current dayOffset and visibleDays
    const brushStartDate = new Date(today);
    brushStartDate.setDate(brushStartDate.getDate() + dayOffset);
    const brushEndDate = new Date(brushStartDate);
    brushEndDate.setDate(brushEndDate.getDate() + visibleDays);
    
    const brushStart = xScale(brushStartDate);
    const brushEnd = xScale(brushEndDate);
    
    // D3 Brush
    const brush = d3.brushX()
      .extent([[0, 0], [width, innerHeight]])
      .on('brush', function(event) {
        if (!event.sourceEvent) return; // Ignore programmatic moves
        
        // Snap to days during drag
        const [x0, x1] = event.selection;
        const d0 = xScale.invert(x0);
        const d1 = xScale.invert(x1);
        
        // Round to nearest day
        const snappedStart = d3.timeDay.round(d0);
        const snappedEnd = d3.timeDay.round(d1);
        
        // Enforce min/max day range (3-14 days)
        let numDays = Math.round((snappedEnd - snappedStart) / (1000 * 60 * 60 * 24));
        numDays = Math.max(3, Math.min(14, numDays));
        
        // Update brush position visually (snapped)
        d3.select(this).call(brush.move, [
          xScale(snappedStart),
          xScale(d3.timeDay.offset(snappedStart, numDays))
        ]);
      })
      .on('end', function(event) {
        if (!event.sourceEvent || !event.selection) return;
        
        const [x0, x1] = event.selection;
        const d0 = xScale.invert(x0);
        const d1 = xScale.invert(x1);
        
        // Round to nearest day
        const snappedStart = d3.timeDay.round(d0);
        const snappedEnd = d3.timeDay.round(d1);
        
        // Enforce min/max day range (3-14 days)
        let numDays = Math.round((snappedEnd - snappedStart) / (1000 * 60 * 60 * 24));
        numDays = Math.max(3, Math.min(14, numDays));
        
        // Calculate offset from today
        const newOffset = Math.round((snappedStart - today) / (1000 * 60 * 60 * 24));
        
        // Final snap
        const finalEnd = d3.timeDay.offset(snappedStart, numDays);
        d3.select(this).call(brush.move, [xScale(snappedStart), xScale(finalEnd)]);
        
        // Notify parent
        onBrushChange?.(newOffset, numDays);
      });
    
    // Complementary orange color (to lilac/purple)
    const brushColor = '#f97316'; // Orange-500
    
    // Create brush group
    const brushGroup = g.append('g')
      .attr('class', 'brush')
      .call(brush);
    
    // Store ref for external updates
    brushRef.current = { brush, brushGroup, xScale };
    
    // Set initial brush position
    brushGroup.call(brush.move, [brushStart, brushEnd]);
    
    // Style the brush selection - orange semi-transparent fill with border
    brushGroup.selectAll('.selection')
      .attr('fill', brushColor)
      .attr('fill-opacity', 0.2)
      .attr('stroke', brushColor)
      .attr('stroke-width', 2)
      .attr('rx', 4);
    
    // Style handles - thinner
    brushGroup.selectAll('.handle')
      .attr('fill', brushColor)
      .attr('width', 4)
      .attr('rx', 2);
    
  }, [days, timeBlocksByDay, startDate, endDate, totalDays, today, height, dayOffset, visibleDays, onBrushChange]);
  
  // Update brush position when dayOffset or visibleDays changes externally
  useEffect(() => {
    if (!brushRef.current) return;
    
    const { brush, brushGroup, xScale } = brushRef.current;
    
    const brushStartDate = new Date(today);
    brushStartDate.setDate(brushStartDate.getDate() + dayOffset);
    const brushEndDate = new Date(brushStartDate);
    brushEndDate.setDate(brushEndDate.getDate() + visibleDays);
    
    const brushStart = xScale(brushStartDate);
    const brushEnd = xScale(brushEndDate);
    
    // Move brush without triggering events
    brushGroup.call(brush.move, [brushStart, brushEnd]);
  }, [dayOffset, visibleDays, today]);
  
  return (
    <div className="timeline-brush-container">
      <svg 
        ref={svgRef} 
        width="100%" 
        height={height}
        style={{ display: 'block' }}
      />
    </div>
  );
};

export default TimelineBrush;
