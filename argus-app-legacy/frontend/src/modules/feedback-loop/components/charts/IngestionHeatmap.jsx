/**
 * IngestionHeatmap
 * 
 * D3-powered heatmap showing batch ingestions over time.
 * Each row = module (HS + SL), each column = date, cell color = match quality.
 */
import React, { useRef, useEffect, useMemo } from 'react';
import * as d3 from 'd3';

// CMX color palette
const COLORS = {
  full: '#28a745',      // Green - Full match
  partial: '#ffc107',   // Yellow/Amber - Partial match
  miss: '#dc3545',      // Red - Miss
  empty: '#e9ecef',     // Light grey - No data
  selected: '#6f42c1',  // CMX Purple - Selected border
  hover: '#e9d8fd',     // Light purple - Hover
};

const CELL_SIZE = 16;
const CELL_GAP = 2;
const LABEL_WIDTH = 120;
const DATE_HEIGHT = 40;
const LEGEND_HEIGHT = 30;

export default function IngestionHeatmap({
  data,
  mode = 'day',
  selectedBatches = {},
  onBatchToggle,
  onSelectAllModule,
}) {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  
  // Get all unique dates across all modules
  const allDates = useMemo(() => {
    const dateSet = new Set();
    data.forEach(module => {
      module.batches.forEach(batch => {
        dateSet.add(batch.date);
      });
    });
    return Array.from(dateSet).sort();
  }, [data]);
  
  // Group dates by mode (day/week/month)
  const groupedDates = useMemo(() => {
    if (mode === 'day') return allDates;
    
    const groups = new Map();
    allDates.forEach(dateStr => {
      const date = new Date(dateStr);
      let key;
      
      if (mode === 'week') {
        // Week number + year
        const yearStart = new Date(date.getFullYear(), 0, 1);
        const weekNum = Math.ceil(((date - yearStart) / 86400000 + yearStart.getDay() + 1) / 7);
        key = `${date.getFullYear()}-W${weekNum.toString().padStart(2, '0')}`;
      } else {
        // Month + year
        key = `${date.getFullYear()}-${(date.getMonth() + 1).toString().padStart(2, '0')}`;
      }
      
      if (!groups.has(key)) {
        groups.set(key, []);
      }
      groups.get(key).push(dateStr);
    });
    
    return Array.from(groups.keys()).sort();
  }, [allDates, mode]);
  
  // Create a map from grouped date key to original dates
  const dateGroups = useMemo(() => {
    if (mode === 'day') {
      const map = new Map();
      allDates.forEach(d => map.set(d, [d]));
      return map;
    }
    
    const groups = new Map();
    allDates.forEach(dateStr => {
      const date = new Date(dateStr);
      let key;
      
      if (mode === 'week') {
        const yearStart = new Date(date.getFullYear(), 0, 1);
        const weekNum = Math.ceil(((date - yearStart) / 86400000 + yearStart.getDay() + 1) / 7);
        key = `${date.getFullYear()}-W${weekNum.toString().padStart(2, '0')}`;
      } else {
        key = `${date.getFullYear()}-${(date.getMonth() + 1).toString().padStart(2, '0')}`;
      }
      
      if (!groups.has(key)) {
        groups.set(key, []);
      }
      groups.get(key).push(dateStr);
    });
    
    return groups;
  }, [allDates, mode]);
  
  // Render with D3
  useEffect(() => {
    if (!svgRef.current || !data.length || !groupedDates.length) return;
    
    const width = LABEL_WIDTH + groupedDates.length * (CELL_SIZE + CELL_GAP) + 20;
    const height = DATE_HEIGHT + data.length * (CELL_SIZE + CELL_GAP) + LEGEND_HEIGHT;
    
    const svg = d3.select(svgRef.current)
      .attr('width', width)
      .attr('height', height);
    
    // Clear existing content
    svg.selectAll('*').remove();
    
    const g = svg.append('g')
      .attr('transform', `translate(0, ${DATE_HEIGHT})`);
    
    // X scale (dates)
    const xScale = d3.scaleBand()
      .domain(groupedDates)
      .range([LABEL_WIDTH, width - 20])
      .padding(0.1);
    
    // Y scale (modules)
    const yScale = d3.scaleBand()
      .domain(data.map(d => d.module))
      .range([0, data.length * (CELL_SIZE + CELL_GAP)])
      .padding(0.1);
    
    // Date labels (top)
    const dateLabels = svg.append('g')
      .attr('class', 'date-labels')
      .attr('transform', `translate(0, ${DATE_HEIGHT - 5})`);
    
    dateLabels.selectAll('text')
      .data(groupedDates)
      .enter()
      .append('text')
      .attr('x', d => xScale(d) + xScale.bandwidth() / 2)
      .attr('y', 0)
      .attr('text-anchor', 'middle')
      .attr('font-size', '10px')
      .attr('fill', '#666')
      .text(d => {
        if (mode === 'day') {
          return new Date(d).getDate().toString();
        }
        return d.split('-')[1] || d;
      });
    
    // Module labels (left)
    const moduleLabels = g.append('g')
      .attr('class', 'module-labels');
    
    moduleLabels.selectAll('text')
      .data(data)
      .enter()
      .append('text')
      .attr('x', LABEL_WIDTH - 5)
      .attr('y', d => yScale(d.module) + CELL_SIZE / 2)
      .attr('text-anchor', 'end')
      .attr('dominant-baseline', 'middle')
      .attr('font-size', '11px')
      .attr('fill', '#333')
      .attr('cursor', 'pointer')
      .text(d => `${d.hs} - ${d.sl}`.substring(0, 15))
      .on('click', (event, d) => {
        if (onSelectAllModule) onSelectAllModule(d.module);
      });
    
    // Cells
    data.forEach(module => {
      const rowG = g.append('g')
        .attr('class', 'module-row')
        .attr('transform', `translate(0, ${yScale(module.module)})`);
      
      groupedDates.forEach((dateKey, i) => {
        // Get original dates for this group
        const originalDates = dateGroups.get(dateKey) || [];
        
        // Aggregate data for this cell
        let totalFull = 0, totalPartial = 0, totalMiss = 0, totalCount = 0;
        
        originalDates.forEach(dateStr => {
          const batch = module.batches.find(b => b.date === dateStr);
          if (batch) {
            totalFull += batch.full_match_count;
            totalPartial += batch.partial_count;
            totalMiss += batch.miss_count;
            totalCount += batch.total_count;
          }
        });
        
        // Determine cell color
        let fillColor = COLORS.empty;
        if (totalCount > 0) {
          const fullPct = totalFull / totalCount;
          const partialPct = totalPartial / totalCount;
          const missPct = totalMiss / totalCount;
          
          // Dominant category
          if (fullPct >= partialPct && fullPct >= missPct) {
            fillColor = COLORS.full;
          } else if (partialPct >= fullPct && partialPct >= missPct) {
            fillColor = COLORS.partial;
          } else {
            fillColor = COLORS.miss;
          }
        }
        
        // Is selected?
        const selectedSet = selectedBatches[module.module] || new Set();
        const isSelected = originalDates.some(d => selectedSet.has(d));
        
        // Cell
        const cell = rowG.append('rect')
          .attr('x', xScale(dateKey))
          .attr('y', 0)
          .attr('width', xScale.bandwidth())
          .attr('height', CELL_SIZE)
          .attr('rx', 2)
          .attr('fill', fillColor)
          .attr('stroke', isSelected ? COLORS.selected : 'none')
          .attr('stroke-width', isSelected ? 2 : 0)
          .attr('cursor', totalCount > 0 ? 'pointer' : 'default')
          .attr('opacity', totalCount > 0 ? 1 : 0.3);
        
        // Interactivity
        if (totalCount > 0) {
          cell
            .on('mouseover', function() {
              d3.select(this).attr('opacity', 0.8);
            })
            .on('mouseout', function() {
              d3.select(this).attr('opacity', 1);
            })
            .on('click', () => {
              if (onBatchToggle && originalDates.length > 0) {
                // For grouped mode, toggle the first date (or all)
                originalDates.forEach(d => onBatchToggle(module.module, d));
              }
            });
        }
        
        // Tooltip
        if (totalCount > 0) {
          cell.append('title')
            .text(`${module.hs} - ${module.sl}\n${dateKey}\nFull: ${totalFull} (${(totalFull/totalCount*100).toFixed(1)}%)\nPartial: ${totalPartial} (${(totalPartial/totalCount*100).toFixed(1)}%)\nMiss: ${totalMiss} (${(totalMiss/totalCount*100).toFixed(1)}%)\nTotal: ${totalCount}`);
        }
      });
    });
    
    // Legend
    const legendG = svg.append('g')
      .attr('class', 'legend')
      .attr('transform', `translate(${LABEL_WIDTH}, ${height - LEGEND_HEIGHT + 10})`);
    
    const legendItems = [
      { label: 'Full Match', color: COLORS.full },
      { label: 'Partial Match', color: COLORS.partial },
      { label: 'Miss', color: COLORS.miss },
      { label: 'No Data', color: COLORS.empty },
    ];
    
    legendItems.forEach((item, i) => {
      const x = i * 100;
      legendG.append('rect')
        .attr('x', x)
        .attr('y', 0)
        .attr('width', 12)
        .attr('height', 12)
        .attr('rx', 2)
        .attr('fill', item.color);
      
      legendG.append('text')
        .attr('x', x + 16)
        .attr('y', 10)
        .attr('font-size', '10px')
        .attr('fill', '#666')
        .text(item.label);
    });
    
  }, [data, groupedDates, dateGroups, mode, selectedBatches, onBatchToggle, onSelectAllModule]);
  
  return (
    <div 
      ref={containerRef} 
      className="ingestion-heatmap"
      style={{ overflow: 'auto', width: '100%', height: '100%' }}
    >
      <svg ref={svgRef}></svg>
    </div>
  );
}

