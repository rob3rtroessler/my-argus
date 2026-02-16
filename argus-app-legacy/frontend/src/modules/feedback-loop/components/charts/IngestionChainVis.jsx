/**
 * IngestionChainVis
 * 
 * D3-powered timeline visualization showing batch ingestions as connected chains.
 * Each module (HS + SL) gets a row with:
 *   - Left: Timeline of batches as circles connected by chains
 *   - Right: Summary panel with avatar, volume bar, and donut charts
 * 
 * Key features:
 *   - Circles sized by batch volume
 *   - Grey base chain connecting all batches
 *   - Purple chain connecting selected batches
 *   - Multi-select per module
 *   - Hover effects with light purple chain
 *   - Vertical time indicator following cursor
 *   - Fixed-width summary panel on right
 */
import React, { useState, useRef, useEffect, useCallback, useMemo } from 'react';
import * as d3 from 'd3';
import { parseLocalDate } from '../../utils/dateUtils';

// =============================================================================
// Configuration
// =============================================================================

const CONFIG = {
  // Layout
  margin: { top: 8, right: 10, bottom: 10, left: 10 },  // Reduced top margin since we have header
  headerHeight: 44,          // Two-line sticky header height
  headerRow1Y: 14,           // Y position for conceptual section labels
  headerRow2Y: 34,           // Y position for column labels
  rowHeight: 38,
  timelineRatio: 0.35,       // 35% for timeline (left side)
  hideSummaryThreshold: 600, // Hide summary panel below this container width
  gapWidth: 12,
  summaryPadX: 6,
  avatarRadius: 0,           // No avatar circle now, but keep for connector positioning
  
  // Circle sizing
  minRadius: 4,
  maxRadius: 12,
  
  // Cell sizing for breakdown columns
  cellWidth: 38,
  cellHeight: 20,
  cellGap: 2,
  
  // FIXED column widths (shared between header and body)
  cols: {
    hsPillW: 52,
    slPillW: 44,
    volBarW: 50,
    volLabelW: 45,
    donutW: 24,
    pctLabelW: 36,
    gap: 4,
    sectionGap: 16,
    fpBarW: 5,
    fpGapW: 2,
    fpBars: 8,
  },
  
  // Colors
  colors: {
    // Chains
    baseChain: '#d5d9de',
    hoverChain: '#b39ddb',
    selectedChain: '#7e57c2',
    
    // Circles
    circleUnselFill: '#e4e7eb',
    circleUnselStroke: '#b5bcc4',
    circleSelFill: '#ffffff',
    circleSelStroke: '#7e57c2',
    circleHoverStroke: '#7e57c2',
    
    // Connectors
    connector: 'rgba(0,0,0,0.2)',
    
    // Summary
    volBg: '#eef2f7',
    volFg: '#9aa0a6',
    donutAuto: '#336B7F',    // Legacy teal for automated
    donutManual: '#BE9E90',  // Legacy tan/beige for manual cases
    
    // Service line pills
    slRadiology: { bg: '#e3f2fd', border: '#bbdefb', text: '#1976d2' },  // Blue for Radiology
    slPathology: { bg: '#fce4ec', border: '#f8bbd0', text: '#c2185b' },  // Pink for Pathology
    slDefault: { bg: '#f5f5f5', border: '#e0e0e0', text: '#616161' },    // Grey for others
    
    // Match quality
    fullMatch: '#28a745',
    partialMatch: '#ffc107',
    miss: '#dc3545',
    missOff: '#e6e9ef',
    
    // Breakdown cells
    cellBg: '#fafafa',
    cellHover: '#e8e8ff',
    cellOpportunity: 'rgba(126, 87, 194, 0.12)',  // Manual Full - purple tint
    cellRevision: 'rgba(255, 152, 0, 0.12)',      // Auto Miss - orange tint
    cellText: '#444',
    cellTextHighlight: '#7e57c2',
    
    // UI
    gapBg: '#fafbfc',
    timeIndicator: 'rgba(0,0,0,0.15)',
    tooltipBg: '#ffffff',
  }
};

// =============================================================================
// Helper Functions
// =============================================================================

/**
 * Stable hash function for consistent random values
 */
function stableHash01(str) {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return (h >>> 0) / 4294967295;
}

/**
 * Calculate column positions for summary panel.
 * Used by both header (React) and body (D3) for perfect alignment.
 * 
 * @param {number} plotWidth - Width of timeline area
 * @returns {Object} Column x positions and section widths
 */
function getColumnLayout(plotWidth) {
  const c = CONFIG.cols;
  const cellW = CONFIG.cellWidth;
  
  // Section 1: Module Info
  const section1Width = c.hsPillW + c.slPillW + c.volBarW + c.volLabelW + c.donutW + c.pctLabelW + 16;
  
  // Fingerprint dimensions
  const fpWidth = c.fpBars * c.fpBarW + (c.fpBars - 1) * c.fpGapW; // 8 bars * 5px + 7 gaps * 2px = 54px
  
  // Section 2 & 3: Auto/Manual breakdown (Tot + Rev/Opp + Fingerprint)
  const section2Width = (cellW + c.gap) * 2 + fpWidth + c.gap + 8;
  const section3Width = section2Width;
  
  // Start positions (relative to margin, without margin.left offset)
  const startX = plotWidth + CONFIG.gapWidth + CONFIG.summaryPadX;
  const section1End = startX + section1Width;
  const section2End = section1End + c.sectionGap + section2Width;
  
  return {
    // Dimensions
    section1Width,
    section2Width,
    section3Width,
    fpWidth,
    
    // Section boundaries
    startX,
    section1End,
    section2End,
    
    // Module Info columns
    hs: startX,
    sl: startX + c.hsPillW + 4,
    volBar: startX + c.hsPillW + c.slPillW + 8,
    volLabel: startX + c.hsPillW + c.slPillW + c.volBarW + 12,
    donut: startX + c.hsPillW + c.slPillW + c.volBarW + c.volLabelW + 16,
    pctLabel: startX + c.hsPillW + c.slPillW + c.volBarW + c.volLabelW + c.donutW + 20,
    
    // Dividers
    divider1: section1End + c.sectionGap / 2,
    divider2: section2End + c.sectionGap / 2,
    
    // Automated section columns
    auto_total: section1End + c.sectionGap,
    auto_revisions: section1End + c.sectionGap + cellW + c.gap,
    auto_fingerprint: section1End + c.sectionGap + (cellW + c.gap) * 2,
    
    // Manual section columns
    manual_total: section2End + c.sectionGap,
    manual_full: section2End + c.sectionGap + cellW + c.gap,
    manual_fingerprint: section2End + c.sectionGap + (cellW + c.gap) * 2,
    
    // For header label centering
    hsPillW: c.hsPillW,
    slPillW: c.slPillW,
    volBarW: c.volBarW,
    volLabelW: c.volLabelW,
    donutW: c.donutW,
    pctLabelW: c.pctLabelW,
    cellW,
    cellGap: c.gap,
    sectionGap: c.sectionGap,
  };
}

/**
 * Parse date string as LOCAL time (not UTC)
 * 
 * JavaScript's new Date("2026-01-01") parses as UTC midnight,
 * which shifts to the previous day in US timezones.
 * This function ensures dates are interpreted as local midnight.
 * 
 * @param {string} dateStr - Date string in "YYYY-MM-DD" format
 * @returns {Date} - Date object in local time
 */
// parseLocalDate is now imported from ../../utils/dateUtils

/**
 * Aggregate batches by week
 */
function aggregateByWeek(byModule) {
  const result = new Map();
  
  for (const [module, batches] of byModule) {
    const weekly = new Map();
    
    for (const batch of batches) {
      const d = parseLocalDate(batch.date);
      const dow = d.getDay();
      const offset = dow === 0 ? -6 : 1 - dow; // Monday start
      const monday = new Date(d);
      monday.setDate(d.getDate() + offset);
      const key = monday.toISOString().slice(0, 10);
      
      const prev = weekly.get(key) || {
        ...batch,
        date: key,
        batchDate: monday,
        total_count: 0,
        full_match_count: 0,
        partial_count: 0,
        miss_count: 0,
      };
      
      prev.total_count += batch.total_count || 0;
      prev.full_match_count += batch.full_match_count || 0;
      prev.partial_count += batch.partial_count || 0;
      prev.miss_count += batch.miss_count || 0;
      
      weekly.set(key, prev);
    }
    
    result.set(module, Array.from(weekly.values()));
  }
  
  return result;
}

/**
 * Aggregate batches by month
 */
function aggregateByMonth(byModule) {
  const result = new Map();
  
  for (const [module, batches] of byModule) {
    const monthly = new Map();
    
    for (const batch of batches) {
      const d = parseLocalDate(batch.date);
      const key = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-01`;
      const monthDate = parseLocalDate(key);
      
      const prev = monthly.get(key) || {
        ...batch,
        date: key,
        batchDate: monthDate,
        total_count: 0,
        full_match_count: 0,
        partial_count: 0,
        miss_count: 0,
      };
      
      prev.total_count += batch.total_count || 0;
      prev.full_match_count += batch.full_match_count || 0;
      prev.partial_count += batch.partial_count || 0;
      prev.miss_count += batch.miss_count || 0;
      
      monthly.set(key, prev);
    }
    
    result.set(module, Array.from(monthly.values()));
  }
  
  return result;
}

// =============================================================================
// Main Component
// =============================================================================

export default function IngestionChainVis({
  data,
  mode = 'day',
  selectedBatches = {},
  onBatchToggle,
  onSelectAllModule,
  onSelectionChange,
  onCellClick,          // Callback when breakdown cell is clicked: ({ hs, sl, batch_dates, case_status, match_type, sort_by }) => void
  externalHint = null,  // External hint from parent (e.g., button hover)
}) {
  const containerRef = useRef(null);
  const svgRef = useRef(null);
  const isInitialized = useRef(false);
  
  // Info bar state for hover details
  const [hoverInfo, setHoverInfo] = useState(null);
  
  // Cursor date for timeline hover (independent of batch hover)
  const [cursorDate, setCursorDate] = useState(null);
  
  // Refs for D3 elements
  const scalesRef = useRef({});
  const layersRef = useRef({});
  
  // ==========================================================================
  // Data Processing
  // ==========================================================================
  
  const processedData = useMemo(() => {
    if (!data || data.length === 0) return { modules: [], dateExtent: [new Date(), new Date()], maxCount: 1 };
    
    // Group by module
    const byModule = new Map();
    
    data.forEach(module => {
      const moduleKey = module.module;
      const batches = module.batches.map(b => ({
        ...b,
        module: moduleKey,
        hs: module.hs,
        sl: module.sl,
        batchDate: parseLocalDate(b.date),
      }));
      byModule.set(moduleKey, batches);
    });
    
    // Aggregate based on mode
    let aggregated = byModule;
    if (mode === 'week') {
      aggregated = aggregateByWeek(byModule);
    } else if (mode === 'month') {
      aggregated = aggregateByMonth(byModule);
    }
    
    // Apply time window filter
    const allDates = [];
    aggregated.forEach(batches => {
      batches.forEach(b => allDates.push(b.batchDate));
    });
    
    const maxDate = d3.max(allDates) || new Date();
    let cutoffDate = null;
    
    if (mode === 'week') {
      cutoffDate = new Date(maxDate);
      cutoffDate.setMonth(cutoffDate.getMonth() - 6);
    } else if (mode === 'day') {
      cutoffDate = new Date(maxDate);
      cutoffDate.setMonth(cutoffDate.getMonth() - 2);
    }
    
    // Filter and sort
    const modules = [];
    let maxCount = 1;
    
    aggregated.forEach((batches, moduleKey) => {
      const filtered = cutoffDate 
        ? batches.filter(b => b.batchDate >= cutoffDate)
        : batches;
      
      const sorted = filtered.sort((a, b) => a.batchDate - b.batchDate);
      
      sorted.forEach(b => {
        if (b.total_count > maxCount) maxCount = b.total_count;
      });
      
      if (sorted.length > 0) {
        const [hs, sl] = moduleKey.split('__');
        modules.push({
          module: moduleKey,
          hs,
          sl,
          batches: sorted,
        });
      }
    });
    
    // Sort modules alphabetically
    modules.sort((a, b) => a.module.localeCompare(b.module));
    
    // Get date extent
    const allFilteredDates = modules.flatMap(m => m.batches.map(b => b.batchDate));
    const dateExtent = d3.extent(allFilteredDates) || [new Date(), new Date()];
    
    return { modules, dateExtent, maxCount };
  }, [data, mode]);
  
  // ==========================================================================
  // Compute selected totals per module
  // ==========================================================================
  
  const getSelectedTotals = useCallback((moduleKey, batches) => {
    const selected = selectedBatches[moduleKey] || new Set();
    
    // Initialize totals with full breakdown including 8-category fingerprint
    const totals = {
      total: 0,
      auto_total: 0,
      auto_full: 0,
      auto_partial: 0,
      auto_miss: 0,
      auto_revisions: 0, // Sum of all non-perfect (partial + miss)
      manual_total: 0,
      manual_full: 0,
      manual_partial: 0,
      manual_miss: 0,
      // 8-category fingerprint for Auto cases
      auto_cpt_match_picd_match_icds_match: 0,
      auto_cpt_match_picd_miss_icds_match: 0,
      auto_cpt_match_picd_match_icds_miss: 0,
      auto_cpt_match_picd_miss_icds_miss: 0,
      auto_cpt_miss_picd_match_icds_match: 0,
      auto_cpt_miss_picd_miss_icds_match: 0,
      auto_cpt_miss_picd_match_icds_miss: 0,
      auto_cpt_miss_picd_miss_icds_miss: 0,
      // 8-category fingerprint for Manual cases
      manual_cpt_match_picd_match_icds_match: 0,
      manual_cpt_match_picd_miss_icds_match: 0,
      manual_cpt_match_picd_match_icds_miss: 0,
      manual_cpt_match_picd_miss_icds_miss: 0,
      manual_cpt_miss_picd_match_icds_match: 0,
      manual_cpt_miss_picd_miss_icds_match: 0,
      manual_cpt_miss_picd_match_icds_miss: 0,
      manual_cpt_miss_picd_miss_icds_miss: 0,
    };
    
    batches.forEach(b => {
      if (selected.size === 0 || selected.has(b.date)) {
        totals.total += b.total_count || 0;
        totals.auto_total += b.auto_total || 0;
        totals.auto_full += b.auto_full || 0;
        totals.auto_partial += b.auto_partial || 0;
        totals.auto_miss += b.auto_miss || 0;
        totals.auto_revisions += b.auto_revisions || 0;
        totals.manual_total += b.manual_total || 0;
        totals.manual_full += b.manual_full || 0;
        totals.manual_partial += b.manual_partial || 0;
        totals.manual_miss += b.manual_miss || 0;
        // Auto 8-category fingerprint
        totals.auto_cpt_match_picd_match_icds_match += b.auto_cpt_match_picd_match_icds_match || 0;
        totals.auto_cpt_match_picd_miss_icds_match += b.auto_cpt_match_picd_miss_icds_match || 0;
        totals.auto_cpt_match_picd_match_icds_miss += b.auto_cpt_match_picd_match_icds_miss || 0;
        totals.auto_cpt_match_picd_miss_icds_miss += b.auto_cpt_match_picd_miss_icds_miss || 0;
        totals.auto_cpt_miss_picd_match_icds_match += b.auto_cpt_miss_picd_match_icds_match || 0;
        totals.auto_cpt_miss_picd_miss_icds_match += b.auto_cpt_miss_picd_miss_icds_match || 0;
        totals.auto_cpt_miss_picd_match_icds_miss += b.auto_cpt_miss_picd_match_icds_miss || 0;
        totals.auto_cpt_miss_picd_miss_icds_miss += b.auto_cpt_miss_picd_miss_icds_miss || 0;
        // Manual 8-category fingerprint
        totals.manual_cpt_match_picd_match_icds_match += b.manual_cpt_match_picd_match_icds_match || 0;
        totals.manual_cpt_match_picd_miss_icds_match += b.manual_cpt_match_picd_miss_icds_match || 0;
        totals.manual_cpt_match_picd_match_icds_miss += b.manual_cpt_match_picd_match_icds_miss || 0;
        totals.manual_cpt_match_picd_miss_icds_miss += b.manual_cpt_match_picd_miss_icds_miss || 0;
        totals.manual_cpt_miss_picd_match_icds_match += b.manual_cpt_miss_picd_match_icds_match || 0;
        totals.manual_cpt_miss_picd_miss_icds_match += b.manual_cpt_miss_picd_miss_icds_match || 0;
        totals.manual_cpt_miss_picd_match_icds_miss += b.manual_cpt_miss_picd_match_icds_miss || 0;
        totals.manual_cpt_miss_picd_miss_icds_miss += b.manual_cpt_miss_picd_miss_icds_miss || 0;
      }
    });
    
    // Calculate percentages
    totals.autoPct = totals.total > 0 ? (totals.auto_total / totals.total) * 100 : 0;
    totals.manualPct = 100 - totals.autoPct;
    totals.autoCount = totals.auto_total; // Legacy compatibility
    
    return totals;
  }, [selectedBatches]);
  
  // ==========================================================================
  // D3 Rendering
  // ==========================================================================
  
  const renderChart = useCallback(() => {
    if (!svgRef.current || !containerRef.current) return;
    
    const { modules, dateExtent, maxCount } = processedData;
    if (modules.length === 0) return;
    
    const containerRect = containerRef.current.getBoundingClientRect();
    const containerWidth = containerRect.width || 800;
    
    // Determine if we should show the summary panel
    const showSummary = containerWidth >= CONFIG.hideSummaryThreshold;
    
    const width = containerWidth - CONFIG.margin.left - CONFIG.margin.right;
    
    // Timeline gets timelineRatio of space, summary gets the rest (split into 3 sections)
    const plotWidth = showSummary ? Math.floor(width * CONFIG.timelineRatio) : width;
    const effectiveGapWidth = showSummary ? CONFIG.gapWidth : 0;
    const effectiveSummaryWidth = Math.max(0, width - plotWidth - effectiveGapWidth);
    
    const contentHeight = modules.length * CONFIG.rowHeight;
    const svgHeight = contentHeight + CONFIG.margin.top + CONFIG.margin.bottom;
    
    // Setup SVG
    const svg = d3.select(svgRef.current)
      .attr('width', containerWidth)
      .attr('height', svgHeight);
    
    // Clear and recreate layers on first render
    if (!isInitialized.current) {
      svg.selectAll('*').remove();
      
      const g = svg.append('g')
        .attr('class', 'main-group')
        .attr('transform', `translate(${CONFIG.margin.left}, ${CONFIG.margin.top})`);
      
      layersRef.current = {
        axes: g.append('g').attr('class', 'layer-axes'),
        baseChains: g.append('g').attr('class', 'layer-base-chains'),
        hoverChains: g.append('g').attr('class', 'layer-hover-chains'),
        selectedChains: g.append('g').attr('class', 'layer-selected-chains'),
        rows: g.append('g').attr('class', 'layer-rows'),
        connectors: g.append('g').attr('class', 'layer-connectors'),
        summary: g.append('g').attr('class', 'layer-summary'),
        timeIndicator: g.append('g').attr('class', 'layer-time-indicator'),
      };
      
      // Time indicator line
      layersRef.current.timeIndicator.append('line')
        .attr('class', 'time-line')
        .attr('stroke', CONFIG.colors.timeIndicator)
        .attr('stroke-width', 1)
        .attr('stroke-dasharray', '3,3')
        .style('opacity', 0);
      
      // Time indicator label
      layersRef.current.timeIndicator.append('text')
        .attr('class', 'time-label')
        .attr('font-size', 11)
        .attr('fill', '#666')
        .attr('text-anchor', 'middle')
        .style('opacity', 0);
      
      // Gap background
      layersRef.current.axes.append('rect')
        .attr('class', 'gap-bg')
        .attr('fill', CONFIG.colors.gapBg);
      
      // Divider line
      layersRef.current.axes.append('line')
        .attr('class', 'divider')
        .attr('stroke', 'rgba(0,0,0,0.1)');
      
      // X-axis group
      layersRef.current.axes.append('g').attr('class', 'x-axis');
      
      isInitialized.current = true;
    }
    
    // Scales
    const xScale = d3.scaleTime()
      .domain(dateExtent)
      .range([0, plotWidth]);
    
    const yScale = d3.scaleBand()
      .domain(modules.map(m => m.module))
      .range([0, contentHeight]);
    
    const rScale = d3.scaleLinear()
      .domain([0, maxCount])
      .range([CONFIG.minRadius, CONFIG.maxRadius]);
    
    scalesRef.current = { xScale, yScale, rScale, plotWidth, contentHeight };
    
    // X-axis removed - we use the header axis instead
    // Hide any existing x-axis elements
    layersRef.current.axes.select('.x-axis')
      .style('display', 'none');
    
    // Gap background (only if showing summary)
    layersRef.current.axes.select('.gap-bg')
      .attr('x', plotWidth)
      .attr('y', 0)
      .attr('width', showSummary ? effectiveGapWidth : 0)
      .attr('height', contentHeight)
      .style('opacity', showSummary ? 1 : 0);
    
    // Divider (only if showing summary)
    layersRef.current.axes.select('.divider')
      .attr('x1', plotWidth)
      .attr('x2', plotWidth)
      .attr('y1', 0)
      .attr('y2', contentHeight)
      .style('opacity', showSummary ? 1 : 0);
    
    // Line generator
    const lineGenerator = d3.line()
      .x(d => xScale(d.batchDate))
      .y(CONFIG.rowHeight / 2)
      .curve(d3.curveMonotoneX);
    
    // =======================================================================
    // BASE CHAINS (grey, always visible)
    // =======================================================================
    
    const baseChains = layersRef.current.baseChains.selectAll('path.base-chain')
      .data(modules, d => d.module);
    
    baseChains.exit().remove();
    
    baseChains.enter()
      .append('path')
      .attr('class', 'base-chain')
      .attr('fill', 'none')
      .attr('stroke', CONFIG.colors.baseChain)
      .attr('stroke-width', 1.5)
      .merge(baseChains)
      .attr('transform', d => `translate(0, ${yScale(d.module)})`)
      .attr('d', d => lineGenerator(d.batches));
    
    // =======================================================================
    // SELECTED CHAINS (purple, connects selected batches)
    // =======================================================================
    
    const selectedChains = layersRef.current.selectedChains.selectAll('path.selected-chain')
      .data(modules, d => d.module);
    
    selectedChains.exit().remove();
    
    selectedChains.enter()
      .append('path')
      .attr('class', 'selected-chain')
      .attr('fill', 'none')
      .attr('stroke', CONFIG.colors.selectedChain)
      .attr('stroke-width', 2.5)
      .merge(selectedChains)
      .attr('transform', d => `translate(0, ${yScale(d.module)})`)
      .each(function(d) {
        const selected = selectedBatches[d.module] || new Set();
        const selectedPts = d.batches.filter(b => selected.has(b.date));
        
        if (selectedPts.length >= 2) {
          d3.select(this)
            .attr('d', lineGenerator(selectedPts))
            .style('opacity', 1);
        } else {
          d3.select(this).style('opacity', 0);
        }
      });
    
    // =======================================================================
    // ROW GROUPS (circles)
    // =======================================================================
    
    const rows = layersRef.current.rows.selectAll('g.module-row')
      .data(modules, d => d.module);
    
    rows.exit().remove();
    
    const rowsEnter = rows.enter()
      .append('g')
      .attr('class', 'module-row');
    
    const rowsMerge = rowsEnter.merge(rows)
      .attr('transform', d => `translate(0, ${yScale(d.module)})`);
    
    // Circles within each row
    rowsMerge.each(function(moduleData) {
      const row = d3.select(this);
      const moduleKey = moduleData.module;
      const selected = selectedBatches[moduleKey] || new Set();
      
      const circles = row.selectAll('circle.batch-circle')
        .data(moduleData.batches, d => d.date);
      
      circles.exit().remove();
      
      circles.enter()
        .append('circle')
        .attr('class', 'batch-circle')
        .attr('cy', CONFIG.rowHeight / 2)
        .style('cursor', 'pointer')
        .merge(circles)
        .attr('cx', d => xScale(d.batchDate))
        .attr('r', d => rScale(d.total_count))
        .attr('fill', d => selected.has(d.date) ? CONFIG.colors.circleSelFill : CONFIG.colors.circleUnselFill)
        .attr('stroke', d => selected.has(d.date) ? CONFIG.colors.circleSelStroke : CONFIG.colors.circleUnselStroke)
        .attr('stroke-width', d => selected.has(d.date) ? 2.5 : 1.5)
        .on('mouseenter', function(event, d) {
          // Highlight circle
          d3.select(this)
            .attr('stroke', CONFIG.colors.circleHoverStroke)
            .attr('stroke-width', 3);
          
          // Show hover chain for entire module
          const fullChainData = moduleData.batches;
          layersRef.current.hoverChains.selectAll('path.hover-chain').remove();
          layersRef.current.hoverChains.append('path')
            .attr('class', 'hover-chain')
            .attr('fill', 'none')
            .attr('stroke', CONFIG.colors.hoverChain)
            .attr('stroke-width', 2)
            .attr('transform', `translate(0, ${yScale(moduleKey)})`)
            .attr('d', lineGenerator(fullChainData));
          
          // Show batch info in the info bar
          showBatchInfo(d, moduleData);
        })
        .on('mouseleave', function(event, d) {
          // Restore circle
          const isSelected = selected.has(d.date);
          d3.select(this)
            .attr('stroke', isSelected ? CONFIG.colors.circleSelStroke : CONFIG.colors.circleUnselStroke)
            .attr('stroke-width', isSelected ? 2.5 : 1.5);
          
          // Remove hover chain
          layersRef.current.hoverChains.selectAll('path.hover-chain').remove();
          
          // Hide batch info
          hideBatchInfo();
        })
        .on('click', function(event, d) {
          event.stopPropagation();
          if (onBatchToggle) {
            onBatchToggle(moduleKey, d.date);
          }
        });
    });
    
    // =======================================================================
    // CONNECTORS (dashed lines from last circle to summary) - only if showing summary
    // =======================================================================
    
    if (showSummary) {
      const summaryStartX = plotWidth + effectiveGapWidth + CONFIG.summaryPadX + CONFIG.avatarRadius;
      
      const connectors = layersRef.current.connectors.selectAll('line.connector')
        .data(modules, d => d.module);
      
      connectors.exit().remove();
      
      connectors.enter()
        .append('line')
        .attr('class', 'connector')
        .attr('stroke', CONFIG.colors.connector)
        .attr('stroke-width', 1)
        .attr('stroke-dasharray', '3,3')
        .merge(connectors)
        .each(function(d) {
          const lastBatch = d.batches[d.batches.length - 1];
          if (!lastBatch) return;
          
          const cy = yScale(d.module) + CONFIG.rowHeight / 2;
          
          d3.select(this)
            .attr('x1', xScale(lastBatch.batchDate))
            .attr('y1', cy)
            .attr('x2', summaryStartX)
            .attr('y2', cy);
        });
      
      // =======================================================================
      // SUMMARY PANEL
      // =======================================================================
      
      renderSummaryPanel(modules, yScale, plotWidth, effectiveSummaryWidth);
    } else {
      // Clear connectors and summary when hidden
      if (layersRef.current?.connectors) {
        layersRef.current.connectors.selectAll('line.connector').remove();
      }
      if (layersRef.current?.summary) {
        layersRef.current.summary.selectAll('*').remove();
      }
    }
    
    // =======================================================================
    // MOUSE TRACKING (time indicator)
    // =======================================================================
    
    svg.on('mousemove', function(event) {
      if (!layersRef.current?.axes || !layersRef.current?.timeIndicator) return;
      const [mx] = d3.pointer(event, layersRef.current.axes.node());
      
      if (mx >= 0 && mx <= plotWidth) {
        const date = xScale.invert(mx);
        
        // Update cursor date state for header display
        setCursorDate(date);
        
        // Update D3 time indicator line in body
        layersRef.current.timeIndicator.select('.time-line')
          .attr('x1', mx)
          .attr('x2', mx)
          .attr('y1', 0)
          .attr('y2', contentHeight)
          .style('opacity', 1);
        
        // Hide the D3 label since we show it in the header now
        layersRef.current.timeIndicator.select('.time-label')
          .style('opacity', 0);
      } else {
        setCursorDate(null);
        layersRef.current.timeIndicator.select('.time-line').style('opacity', 0);
        layersRef.current.timeIndicator.select('.time-label').style('opacity', 0);
      }
    });
    
    svg.on('mouseleave', function() {
      setCursorDate(null);
      if (!layersRef.current?.timeIndicator) return;
      layersRef.current.timeIndicator.select('.time-line').style('opacity', 0);
      layersRef.current.timeIndicator.select('.time-label').style('opacity', 0);
    });
    
  }, [processedData, selectedBatches, mode, onBatchToggle, getSelectedTotals]);
  
  // ==========================================================================
  // Summary Panel Rendering
  // ==========================================================================
  
  const renderSummaryPanel = useCallback((modules, yScale, plotWidth, summaryWidth) => {
    // Guard against uninitialized layers
    if (!layersRef.current?.summary) return;
    
    const summaryLayer = layersRef.current.summary;
    const fmt = d3.format(',');
    const cy = CONFIG.rowHeight / 2;
    
    // Use shared column layout calculation for perfect header alignment
    const colX = getColumnLayout(plotWidth);
    const startX = colX.startX;  // Need this for background rect
    const cellW = colX.cellW;
    const cellH = CONFIG.cellHeight;
    const gap = colX.cellGap;
    const fpWidth = colX.fpWidth;
    const section1End = colX.section1End;
    const section2End = colX.section2End;
    const sectionGap = colX.sectionGap;
    
    // Column widths for pill/bar rendering
    const hsPillW = colX.hsPillW;
    const slPillW = colX.slPillW;
    const volBarW = colX.volBarW;
    const volLabelW = colX.volLabelW;
    const donutW = colX.donutW;
    const pctLabelW = colX.pctLabelW;
    
    // Store for use in volume bar rendering
    const volBarWidth = volBarW;
    
    // Breakdown cell definitions (Both Auto and Manual: Tot + Rev/Opp, fingerprint handles distribution)
    const breakdownCells = [
      // Tot = all cases, no filter
      { key: 'auto_total', label: 'Tot', case_status: 'Automated', match_type: null, match_category: null, bg: CONFIG.colors.cellBg },
      // Rev = all non-perfect automated (any revision needed)
      // Note: For Rev, we don't filter - we show all and sort by revisions
      { key: 'auto_revisions', label: 'Rev', case_status: 'Automated', match_type: 'revision', match_category: null, bg: CONFIG.colors.cellRevision },
      // Tot = all manual cases
      { key: 'manual_total', label: 'Tot', case_status: 'Manual', match_type: null, match_category: null, bg: CONFIG.colors.cellBg },
      // Opp = manual perfect matches (opportunities to automate)
      { key: 'manual_full', label: 'Opp', case_status: 'Manual', match_type: 'full', match_category: 'manual_cpt_match_picd_match_icds_match', bg: CONFIG.colors.cellOpportunity },
    ];
    
    // Fingerprint bar definitions for Automated (8 categories, left=best, right=worst)
    // For Auto: Perfect match = grey (no action needed), Non-perfect = orange (revision needed)
    const autoFingerprintBars = [
      { key: 'auto_cpt_match_picd_match_icds_match', label: 'Perfect Match', short: 'CPT✓ PICD✓ ICD✓', isPerfect: true },
      { key: 'auto_cpt_match_picd_miss_icds_match', label: 'CPT + ICDs correct, wrong primary', short: 'CPT✓ PICD✗ ICD✓', isPerfect: false },
      { key: 'auto_cpt_match_picd_match_icds_miss', label: 'CPT + Primary correct, ICDs incomplete', short: 'CPT✓ PICD✓ ICD✗', isPerfect: false },
      { key: 'auto_cpt_match_picd_miss_icds_miss', label: 'Only CPT correct', short: 'CPT✓ PICD✗ ICD✗', isPerfect: false },
      { key: 'auto_cpt_miss_picd_match_icds_match', label: 'All ICDs correct, CPT wrong', short: 'CPT✗ PICD✓ ICD✓', isPerfect: false },
      { key: 'auto_cpt_miss_picd_miss_icds_match', label: 'ICDs present but wrong order, CPT wrong', short: 'CPT✗ PICD✗ ICD✓', isPerfect: false },
      { key: 'auto_cpt_miss_picd_match_icds_miss', label: 'Only Primary ICD correct', short: 'CPT✗ PICD✓ ICD✗', isPerfect: false },
      { key: 'auto_cpt_miss_picd_miss_icds_miss', label: 'Total Miss', short: 'CPT✗ PICD✗ ICD✗', isPerfect: false },
    ];
    
    // Fingerprint bar definitions for Manual distribution (8 categories, left=best, right=worst)
    // For Manual: Perfect match = purple (opportunity), Non-perfect = grey
    const manualFingerprintBars = [
      { key: 'manual_cpt_match_picd_match_icds_match', label: 'Perfect Match', short: 'CPT✓ PICD✓ ICD✓', isPerfect: true },
      { key: 'manual_cpt_match_picd_miss_icds_match', label: 'CPT + ICDs correct, wrong primary', short: 'CPT✓ PICD✗ ICD✓', isPerfect: false },
      { key: 'manual_cpt_match_picd_match_icds_miss', label: 'CPT + Primary correct, ICDs incomplete', short: 'CPT✓ PICD✓ ICD✗', isPerfect: false },
      { key: 'manual_cpt_match_picd_miss_icds_miss', label: 'Only CPT correct', short: 'CPT✓ PICD✗ ICD✗', isPerfect: false },
      { key: 'manual_cpt_miss_picd_match_icds_match', label: 'All ICDs correct, CPT wrong', short: 'CPT✗ PICD✓ ICD✓', isPerfect: false },
      { key: 'manual_cpt_miss_picd_miss_icds_match', label: 'ICDs present but wrong order, CPT wrong', short: 'CPT✗ PICD✗ ICD✓', isPerfect: false },
      { key: 'manual_cpt_miss_picd_match_icds_miss', label: 'Only Primary ICD correct', short: 'CPT✗ PICD✓ ICD✗', isPerfect: false },
      { key: 'manual_cpt_miss_picd_miss_icds_miss', label: 'Total Miss', short: 'CPT✗ PICD✗ ICD✗', isPerfect: false },
    ];
    
    // Get selected batch dates for a module
    const getSelectedDates = (moduleKey) => {
      const sel = selectedBatches[moduleKey] || new Set();
      return sel.size > 0 ? Array.from(sel) : null; // null = all batches
    };
    
    // Max volume for bar scaling
    const maxVolume = d3.max(modules, m => {
      const totals = getSelectedTotals(m.module, m.batches);
      return totals.total;
    }) || 1;
    
    // Donut arc generator
    const donutOuter = 11;
    const donutInner = 6;
    const arc = d3.arc().innerRadius(donutInner).outerRadius(donutOuter);
    
    // Summary rows
    const summaryRows = summaryLayer.selectAll('g.summary-row')
      .data(modules, d => d.module);
    
    summaryRows.exit().remove();
    
    const summaryRowsEnter = summaryRows.enter()
      .append('g')
      .attr('class', 'summary-row');
    
    // Background
    summaryRowsEnter.append('rect')
      .attr('class', 'summary-bg')
      .attr('rx', 4)
      .attr('ry', 4)
      .attr('fill', '#fff')
      .attr('stroke', 'rgba(0,0,0,0.05)');
    
    // Section divider lines (subtle)
    summaryRowsEnter.append('line')
      .attr('class', 'divider-1')
      .attr('stroke', 'rgba(0,0,0,0.08)')
      .attr('stroke-dasharray', '2,2');
    summaryRowsEnter.append('line')
      .attr('class', 'divider-2')
      .attr('stroke', 'rgba(0,0,0,0.08)')
      .attr('stroke-dasharray', '2,2');
    
    // HS pill group
    const hsPillG = summaryRowsEnter.append('g').attr('class', 'hs-pill');
    hsPillG.append('rect').attr('class', 'hs-pill-bg');
    hsPillG.append('text').attr('class', 'hs-pill-text');
    
    // SL pill group
    const slPillG = summaryRowsEnter.append('g').attr('class', 'sl-pill');
    slPillG.append('rect').attr('class', 'sl-pill-bg');
    slPillG.append('text').attr('class', 'sl-pill-text');
    
    // Volume bar group
    const volG = summaryRowsEnter.append('g').attr('class', 'volume');
    volG.append('rect').attr('class', 'vol-bg');
    volG.append('rect').attr('class', 'vol-fg');
    volG.append('text').attr('class', 'vol-label').attr('font-size', 9).attr('fill', '#666');
    
    // Donut group
    summaryRowsEnter.append('g').attr('class', 'donut-auto');
    
    // Fingerprint groups for distribution visualization
    summaryRowsEnter.append('g').attr('class', 'fingerprint-auto');
    summaryRowsEnter.append('g').attr('class', 'fingerprint-manual');
    summaryRowsEnter.append('text').attr('class', 'pct-auto').attr('font-size', 9).attr('fill', CONFIG.colors.donutAuto);
    
    // Breakdown cells container
    summaryRowsEnter.append('g').attr('class', 'breakdown-cells');
    
    // Merge and update
    const summaryRowsMerge = summaryRowsEnter.merge(summaryRows)
      .attr('transform', d => `translate(0, ${yScale(d.module)})`);
    
    // Update each row
    summaryRowsMerge.each(function(d) {
      const g = d3.select(this);
      const totals = getSelectedTotals(d.module, d.batches);
      const batchDates = getSelectedDates(d.module);
      
      // Background
      g.select('.summary-bg')
        .attr('x', startX - 4)
        .attr('y', 2)
        .attr('width', summaryWidth - CONFIG.summaryPadX + 4)
        .attr('height', CONFIG.rowHeight - 4);
      
      // Section dividers (subtle vertical lines)
      g.select('.divider-1')
        .attr('x1', colX.divider1)
        .attr('x2', colX.divider1)
        .attr('y1', 4)
        .attr('y2', CONFIG.rowHeight - 4);
      
      g.select('.divider-2')
        .attr('x1', colX.divider2)
        .attr('x2', colX.divider2)
        .attr('y1', 4)
        .attr('y2', CONFIG.rowHeight - 4);
      
      // HS pill (border-radius 6px like buttons)
      const pillHeight = 18;
      const pillRadius = 6;  // Match button border-radius
      const hsPillG = g.select('.hs-pill');
      hsPillG.select('.hs-pill-bg')
        .attr('x', colX.hs)
        .attr('y', cy - pillHeight / 2)
        .attr('width', hsPillW - 4)
        .attr('height', pillHeight)
        .attr('rx', pillRadius)
        .attr('fill', '#e8f4f8')
        .attr('stroke', 'rgba(51, 107, 127, 0.3)');
      hsPillG.select('.hs-pill-text')
        .attr('x', colX.hs + (hsPillW - 4) / 2)
        .attr('y', cy)
        .attr('text-anchor', 'middle')
        .attr('dominant-baseline', 'middle')
        .attr('font-size', 10)
        .attr('font-weight', 600)
        .attr('fill', '#336B7F')
        .text(d.hs || '—');
      
      // SL pill - different colors for Rad vs Path
      const slAbbrev = d.sl === 'Radiology' ? 'Rad' : (d.sl === 'Pathology' ? 'Path' : d.sl?.substring(0, 4) || '—');
      const slColors = d.sl === 'Radiology' 
        ? CONFIG.colors.slRadiology 
        : (d.sl === 'Pathology' ? CONFIG.colors.slPathology : CONFIG.colors.slDefault);
      
      const slPillG = g.select('.sl-pill');
      slPillG.select('.sl-pill-bg')
        .attr('x', colX.sl)
        .attr('y', cy - pillHeight / 2)
        .attr('width', slPillW - 4)
        .attr('height', pillHeight)
        .attr('rx', pillRadius)
        .attr('fill', slColors.bg)
        .attr('stroke', slColors.border);
      slPillG.select('.sl-pill-text')
        .attr('x', colX.sl + (slPillW - 4) / 2)
        .attr('y', cy)
        .attr('text-anchor', 'middle')
        .attr('dominant-baseline', 'middle')
        .attr('font-size', 10)
        .attr('font-weight', 500)
        .attr('fill', slColors.text)
        .text(slAbbrev);
      
      // Volume bar
      const barHeight = 6;
      const ratio = Math.min(1, totals.total / maxVolume);
      
      const volGrp = g.select('.volume');
      volGrp.select('.vol-bg')
        .attr('x', colX.volBar)
        .attr('y', cy - barHeight / 2)
        .attr('width', volBarW)
        .attr('height', barHeight)
        .attr('rx', 3)
        .attr('fill', CONFIG.colors.volBg);
      
      volGrp.select('.vol-fg')
        .attr('x', colX.volBar)
        .attr('y', cy - barHeight / 2)
        .attr('width', Math.max(3, volBarW * ratio))
        .attr('height', barHeight)
        .attr('rx', 3)
        .attr('fill', CONFIG.colors.volFg);
      
      volGrp.select('.vol-label')
        .attr('x', colX.volLabel)
        .attr('y', cy)
        .attr('dominant-baseline', 'middle')
        .text(fmt(totals.total));
      
      // Automation donut
      const autoPctRounded = Math.round(totals.autoPct);
      const autoEnd = Math.PI * 2 * (autoPctRounded / 100);
      
      const donutG = g.select('.donut-auto')
        .attr('transform', `translate(${colX.donut + donutOuter}, ${cy})`);
      donutG.selectAll('*').remove();
      donutG.append('path').attr('d', arc({ startAngle: 0, endAngle: autoEnd })).attr('fill', CONFIG.colors.donutAuto);
      donutG.append('path').attr('d', arc({ startAngle: autoEnd, endAngle: Math.PI * 2 })).attr('fill', CONFIG.colors.donutManual);
      
      g.select('.pct-auto')
        .attr('x', colX.pctLabel)
        .attr('y', cy)
        .attr('dominant-baseline', 'middle')
        .text(`${autoPctRounded}%`);
      
      // Breakdown cells
      const cellsG = g.select('.breakdown-cells');
      
      const cells = cellsG.selectAll('g.breakdown-cell')
        .data(breakdownCells, c => c.key);
      
      cells.exit().remove();
      
      const cellsEnter = cells.enter()
        .append('g')
        .attr('class', 'breakdown-cell')
        .style('cursor', 'pointer');
      
      cellsEnter.append('rect')
        .attr('class', 'cell-bg')
        .attr('rx', 3)
        .attr('ry', 3);
      
      cellsEnter.append('text')
        .attr('class', 'cell-text')
        .attr('font-size', 10)
        .attr('text-anchor', 'middle')
        .attr('dominant-baseline', 'middle');
      
      const cellsMerge = cellsEnter.merge(cells);
      
      cellsMerge.each(function(cellDef) {
        const cellG = d3.select(this);
        const cellX = colX[cellDef.key];
        const value = totals[cellDef.key] || 0;
        const isHighlight = cellDef.key === 'manual_full' || cellDef.key === 'auto_revisions';
        const hasValue = value > 0;
        
        cellG.attr('transform', `translate(${cellX}, ${cy - cellH / 2})`);
        
        cellG.select('.cell-bg')
          .attr('width', cellW)
          .attr('height', cellH)
          .attr('fill', hasValue ? cellDef.bg : '#f5f5f5')
          .attr('stroke', isHighlight && hasValue ? (cellDef.key === 'manual_full' ? '#7e57c2' : '#ff9800') : 'rgba(0,0,0,0.06)')
          .attr('stroke-width', isHighlight && hasValue ? 1.5 : 1);
        
        cellG.select('.cell-text')
          .attr('x', cellW / 2)
          .attr('y', cellH / 2)
          .attr('fill', hasValue 
            ? (isHighlight ? (cellDef.key === 'manual_full' ? '#7e57c2' : '#e65100') : CONFIG.colors.cellText) 
            : '#ccc')
          .attr('font-weight', isHighlight && hasValue ? 600 : 400)
          .text(hasValue ? fmt(value) : '—');
        
        // Hover effects
        cellG
          .on('mouseenter', function() {
            d3.select(this).select('.cell-bg')
              .attr('fill', CONFIG.colors.cellHover);
            
            // Show info in bottom bar
            const label = cellDef.case_status + (cellDef.match_type ? ` ${cellDef.match_type}` : '');
            setHoverInfo({
              hs: d.hs,
              sl: d.sl,
              cellLabel: label,
              cellValue: value,
              total: totals.total,
              isClickable: true,
            });
          })
          .on('mouseleave', function() {
            d3.select(this).select('.cell-bg')
              .attr('fill', hasValue ? cellDef.bg : '#f5f5f5');
            setHoverInfo(null);
          })
          .on('click', function() {
            if (onCellClick && hasValue) {
              onCellClick({
                hs: d.hs,
                sl: d.sl,
                batch_dates: batchDates, // null means all selected
                case_status: cellDef.case_status,
                match_type: cellDef.match_type,
                match_category: cellDef.match_category, // For filtering by specific pattern
                sort_by: cellDef.key,
              });
            }
          });
      });
      
      // =====================================================================
      // FINGERPRINT GLYPH (Auto Distribution - Revisions highlighted)
      // =====================================================================
      const autoFingerprintG = g.select('.fingerprint-auto');
      const fpBarWidth = 5;
      const fpBarGap = 2;
      const fpMaxHeight = 18;
      const autoFpStartX = colX.auto_fingerprint;
      
      // Get max value for scaling (auto)
      const autoFpValues = autoFingerprintBars.map(bar => totals[bar.key] || 0);
      const autoFpMaxValue = Math.max(...autoFpValues, 1);
      
      // Render auto fingerprint bars
      const autoFpBars = autoFingerprintG.selectAll('rect.fp-bar')
        .data(autoFingerprintBars);
      
      autoFpBars.exit().remove();
      
      autoFpBars.enter()
        .append('rect')
        .attr('class', 'fp-bar')
        .style('cursor', 'pointer')
        .merge(autoFpBars)
        .attr('x', (bar, i) => autoFpStartX + i * (fpBarWidth + fpBarGap))
        .attr('width', fpBarWidth)
        .attr('rx', 1)
        .attr('ry', 1)
        .each(function(bar, i) {
          const value = totals[bar.key] || 0;
          const barHeight = Math.max(2, (value / autoFpMaxValue) * fpMaxHeight);
          
          // Auto: Non-perfect (revisions) = orange, Perfect = grey
          d3.select(this)
            .attr('height', barHeight)
            .attr('y', cy - barHeight / 2)
            .attr('fill', bar.isPerfect ? '#c4c8cc' : '#ff9800')
            .attr('stroke', 'none');
        })
        .on('mouseenter', function(event, bar) {
          const value = totals[bar.key] || 0;
          const pct = totals.auto_total > 0 ? Math.round((value / totals.auto_total) * 100) : 0;
          
          // Highlight this bar (orange for revisions, grey for perfect)
          d3.select(this)
            .attr('fill', bar.isPerfect ? '#9e9e9e' : '#e65100')
            .attr('stroke', bar.isPerfect ? '#757575' : '#e65100')
            .attr('stroke-width', 1);
          
          // Dim other bars
          autoFingerprintG.selectAll('rect.fp-bar')
            .filter((_, idx) => idx !== autoFingerprintBars.indexOf(bar))
            .attr('opacity', 0.4);
          
          // Show detailed info in bottom bar
          setHoverInfo({
            hs: d.hs,
            sl: d.sl,
            fingerprintBar: true,
            barLabel: bar.label,
            barShort: bar.short,
            barValue: value,
            barPct: pct,
            total: totals.auto_total,
            caseStatus: 'Automated',
            isClickable: value > 0,
          });
        })
        .on('mouseleave', function(event, bar) {
          // Reset bar appearance (Auto: Non-perfect = orange, Perfect = grey)
          d3.select(this)
            .attr('fill', bar.isPerfect ? '#c4c8cc' : '#ff9800')
            .attr('stroke', 'none');
          
          // Reset opacity
          autoFingerprintG.selectAll('rect.fp-bar')
            .attr('opacity', 1);
          
          setHoverInfo(null);
        })
        .on('click', function(event, bar) {
          const value = totals[bar.key] || 0;
          if (onCellClick && value > 0) {
            onCellClick({
              hs: d.hs,
              sl: d.sl,
              batch_dates: batchDates,
              case_status: 'Automated',
              match_category: bar.key,
              match_label: bar.label,
              sort_by: bar.key,
            });
          }
        });
      
      // =====================================================================
      // FINGERPRINT GLYPH (Manual Distribution - Opportunities highlighted)
      // =====================================================================
      const manualFingerprintG = g.select('.fingerprint-manual');
      const manualFpStartX = colX.manual_fingerprint;
      
      // Get max value for scaling (manual)
      const manualFpValues = manualFingerprintBars.map(bar => totals[bar.key] || 0);
      const manualFpMaxValue = Math.max(...manualFpValues, 1);
      
      // Render manual fingerprint bars
      const manualFpBars = manualFingerprintG.selectAll('rect.fp-bar')
        .data(manualFingerprintBars);
      
      manualFpBars.exit().remove();
      
      manualFpBars.enter()
        .append('rect')
        .attr('class', 'fp-bar')
        .style('cursor', 'pointer')
        .merge(manualFpBars)
        .attr('x', (bar, i) => manualFpStartX + i * (fpBarWidth + fpBarGap))
        .attr('width', fpBarWidth)
        .attr('rx', 1)
        .attr('ry', 1)
        .each(function(bar, i) {
          const value = totals[bar.key] || 0;
          const barHeight = Math.max(2, (value / manualFpMaxValue) * fpMaxHeight);
          
          // Manual: Perfect (opportunities) = purple, Non-perfect = grey
          d3.select(this)
            .attr('height', barHeight)
            .attr('y', cy - barHeight / 2)
            .attr('fill', bar.isPerfect ? '#7e57c2' : '#c4c8cc')
            .attr('stroke', 'none');
        })
        .on('mouseenter', function(event, bar) {
          const value = totals[bar.key] || 0;
          const pct = totals.manual_total > 0 ? Math.round((value / totals.manual_total) * 100) : 0;
          
          // Highlight this bar
          d3.select(this)
            .attr('fill', bar.isPerfect ? '#5e35b1' : '#7e57c2')
            .attr('stroke', '#7e57c2')
            .attr('stroke-width', 1);
          
          // Dim other bars
          manualFingerprintG.selectAll('rect.fp-bar')
            .filter((_, idx) => idx !== manualFingerprintBars.indexOf(bar))
            .attr('opacity', 0.4);
          
          // Show detailed info in bottom bar
          setHoverInfo({
            hs: d.hs,
            sl: d.sl,
            fingerprintBar: true,
            barLabel: bar.label,
            barShort: bar.short,
            barValue: value,
            barPct: pct,
            total: totals.manual_total,
            caseStatus: 'Manual',
            isClickable: value > 0,
          });
        })
        .on('mouseleave', function(event, bar) {
          // Reset bar appearance (Manual: Perfect = purple, Non-perfect = grey)
          d3.select(this)
            .attr('fill', bar.isPerfect ? '#7e57c2' : '#c4c8cc')
            .attr('stroke', 'none');
          
          // Reset opacity
          manualFingerprintG.selectAll('rect.fp-bar')
            .attr('opacity', 1);
          
          setHoverInfo(null);
        })
        .on('click', function(event, bar) {
          const value = totals[bar.key] || 0;
          if (onCellClick && value > 0) {
            onCellClick({
              hs: d.hs,
              sl: d.sl,
              batch_dates: batchDates,
              case_status: 'Manual',
              match_category: bar.key,
              match_label: bar.label,
              sort_by: bar.key,
            });
          }
        });
    });
  }, [getSelectedTotals, selectedBatches, onCellClick]);
  
  // ==========================================================================
  // Tooltip Functions
  // ==========================================================================
  
  // Show batch info in the bottom info bar
  const showBatchInfo = useCallback((batch, moduleData) => {
    const autoTotal = batch.auto_total || batch.auto_count || 0;
    const autoPct = batch.total_count > 0 ? Math.round((autoTotal / batch.total_count) * 100) : 0;
    const manualPct = 100 - autoPct;
    
    setHoverInfo({
      hs: moduleData.hs,
      sl: moduleData.sl,
      date: batch.batchDate,
      total: batch.total_count,
      autoCount: autoTotal,
      autoPct,
      manualPct,
      // Breakdown details
      autoFull: batch.auto_full || 0,
      autoPartial: batch.auto_partial || 0,
      autoMiss: batch.auto_miss || 0,
      manualFull: batch.manual_full || 0,
      manualPartial: batch.manual_partial || 0,
      manualMiss: batch.manual_miss || 0,
    });
  }, []);
  
  const hideBatchInfo = useCallback(() => {
    setHoverInfo(null);
  }, []);
  
  // ==========================================================================
  // Effects
  // ==========================================================================
  
  // Initial render and updates
  useEffect(() => {
    renderChart();
  }, [renderChart]);
  
  // Resize observer
  useEffect(() => {
    if (!containerRef.current) return;
    
    const resizeObserver = new ResizeObserver(() => {
      isInitialized.current = false; // Force re-render on resize
      renderChart();
    });
    
    resizeObserver.observe(containerRef.current);
    
    return () => resizeObserver.disconnect();
  }, [renderChart]);
  
  // ==========================================================================
  // Render
  // ==========================================================================
  
  const fmt = d3.format(',');
  const formatDate = d3.timeFormat('%b %d, %Y');
  
  // Calculate layout using shared function for perfect alignment
  const containerWidth = containerRef.current?.getBoundingClientRect()?.width || 800;
  const showSummaryHeader = containerWidth >= CONFIG.hideSummaryThreshold;
  const totalWidth = containerWidth - CONFIG.margin.left - CONFIG.margin.right;
  const plotWidth = showSummaryHeader ? Math.floor(totalWidth * CONFIG.timelineRatio) : totalWidth;
  
  // Use shared column layout calculation
  const colLayout = getColumnLayout(plotWidth);
  const { hsPillW, slPillW, volBarW, volLabelW, donutW, pctLabelW, cellW, cellGap, sectionGap } = colLayout;
  const { section1Width, section2Width, fpWidth, startX: summaryStartX, section1End, section2End } = colLayout;
  
  // Time axis for header
  const { dateExtent } = processedData;
  const headerTimeScale = d3.scaleTime()
    .domain(dateExtent)
    .range([CONFIG.margin.left + 8, CONFIG.margin.left + plotWidth - 8]);
  
  // Generate appropriate tick values (4-6 ticks)
  const headerTimeTicks = headerTimeScale.ticks(5);
  const headerTimeFormat = d3.timeFormat('%b %d');
  
  return (
    <div 
      ref={containerRef}
      className="ingestion-chain-vis"
      style={{ 
        width: '100%', 
        height: '100%', 
        display: 'flex',
        flexDirection: 'column',
        position: 'relative',
      }}
    >
      {/* SVG Header - Two-line header with conceptual sections + column labels */}
      {showSummaryHeader && (
        <div style={{ scrollbarGutter: 'stable', flexShrink: 0 }}>
        <svg 
          width="100%" 
          height={CONFIG.headerHeight}
          style={{ 
            display: 'block', 
            background: 'linear-gradient(to bottom, #fafbfc, #fff)',
          }}
        >
          {/* Background */}
          <rect x={0} y={0} width={containerWidth} height={CONFIG.headerHeight} fill="url(#headerGradient2)" />
          <defs>
            <linearGradient id="headerGradient2" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stopColor="#fafbfc" />
              <stop offset="100%" stopColor="#ffffff" />
            </linearGradient>
          </defs>
          
          {/* Row separator line */}
          <line 
            x1={0} y1={22} 
            x2={containerWidth} y2={22} 
            stroke="rgba(0,0,0,0.06)" strokeWidth={1}
          />
          
          {/* Bottom border */}
          <line 
            x1={0} y1={CONFIG.headerHeight - 0.5} 
            x2={containerWidth} y2={CONFIG.headerHeight - 0.5} 
            stroke="#e0e3e8" strokeWidth={1}
          />
          
          {/* ═══════════════════════════════════════════════════════════════════
              ROW 1: CONCEPTUAL SECTION LABELS
              ═══════════════════════════════════════════════════════════════════ */}
          
          {/* Timeline section label - shows date when cursor is in timeline, otherwise section title */}
          {cursorDate ? (
            <text 
              x={CONFIG.margin.left + plotWidth / 2} 
              y={CONFIG.headerRow1Y}
              fontSize="11" fontWeight="600" fill="#7e57c2"
              textAnchor="middle" dominantBaseline="middle"
            >
              {formatDate(cursorDate)}
            </text>
          ) : (
            <text 
              x={CONFIG.margin.left + plotWidth / 2} 
              y={CONFIG.headerRow1Y}
              fontSize="10" fontWeight="600" fill="#868e96"
              textAnchor="middle" dominantBaseline="middle"
              style={{ letterSpacing: '0.04em' }}
            >
              INGESTION TIMELINE
            </text>
          )}
          
          {/* Vertical cursor line - always visible when cursor is in timeline */}
          {cursorDate && (
            <line 
              x1={headerTimeScale(cursorDate)} 
              y1={0}
              x2={headerTimeScale(cursorDate)} 
              y2={CONFIG.headerHeight}
              stroke="rgba(126, 87, 194, 0.4)" strokeWidth={1}
            />
          )}
          
          {/* Module Info section label */}
          <text 
            x={CONFIG.margin.left + summaryStartX + section1Width / 2} 
            y={CONFIG.headerRow1Y}
            fontSize="10" fontWeight="600" fill="#495057"
            textAnchor="middle" dominantBaseline="middle"
            style={{ letterSpacing: '0.04em' }}
          >
            MODULE INFO
          </text>
          
          {/* Automated section background (spans both rows) */}
          <rect 
            x={CONFIG.margin.left + section1End + sectionGap}
            y={2}
            width={section2Width}
            height={CONFIG.headerHeight - 4}
            fill="rgba(51, 107, 127, 0.04)"
            rx={4}
          />
          
          {/* Automated section label (Row 1) */}
          <circle cx={CONFIG.margin.left + section1End + sectionGap + 14} cy={CONFIG.headerRow1Y} r={4} fill={CONFIG.colors.donutAuto} />
          <text 
            x={CONFIG.margin.left + section1End + sectionGap + 24} 
            y={CONFIG.headerRow1Y}
            fontSize="9" fontWeight="600" fill={CONFIG.colors.donutAuto}
            dominantBaseline="middle"
            style={{ letterSpacing: '0.02em' }}
          >
            AUTOMATED FBL
          </text>
          
          {/* Manual section background (spans both rows) */}
          <rect 
            x={CONFIG.margin.left + section2End + sectionGap}
            y={2}
            width={section2Width}
            height={CONFIG.headerHeight - 4}
            fill="rgba(190, 158, 144, 0.06)"
            rx={4}
          />
          
          {/* Manual section label (Row 1) */}
          <circle cx={CONFIG.margin.left + section2End + sectionGap + 14} cy={CONFIG.headerRow1Y} r={4} fill={CONFIG.colors.donutManual} />
          <text 
            x={CONFIG.margin.left + section2End + sectionGap + 24} 
            y={CONFIG.headerRow1Y}
            fontSize="9" fontWeight="600" fill="#8B6F61"
            dominantBaseline="middle"
            style={{ letterSpacing: '0.02em' }}
          >
            MANUAL FBL
          </text>
          
          {/* ═══════════════════════════════════════════════════════════════════
              ROW 2: COLUMN LABELS + TIME AXIS
              ═══════════════════════════════════════════════════════════════════ */}
          
          {/* Time axis with ticks and labels - AXIS TOP (ticks point down toward chart) */}
          {headerTimeTicks.map((tick, i) => {
            const x = headerTimeScale(tick);
            return (
              <g key={i}>
                {/* Date label - centered in Row 2 */}
                <text
                  x={x} y={CONFIG.headerRow2Y}
                  fontSize="9" fill="#868e96"
                  textAnchor="middle" dominantBaseline="middle"
                >
                  {headerTimeFormat(tick)}
                </text>
                {/* Tick mark BELOW the label, pointing down toward chart */}
                <line 
                  x1={x} y1={CONFIG.headerHeight - 6}
                  x2={x} y2={CONFIG.headerHeight}
                  stroke="#c4c8cc" strokeWidth={1}
                />
              </g>
            );
          })}
          
          {/* Module columns: HS, SL */}
          <text 
            x={CONFIG.margin.left + summaryStartX + hsPillW / 2} 
            y={CONFIG.headerRow2Y}
            fontSize="9" fontWeight="500" fill="#868e96"
            textAnchor="middle" dominantBaseline="middle"
          >
            HS
          </text>
          <text 
            x={CONFIG.margin.left + summaryStartX + hsPillW + 4 + slPillW / 2} 
            y={CONFIG.headerRow2Y}
            fontSize="9" fontWeight="500" fill="#868e96"
            textAnchor="middle" dominantBaseline="middle"
          >
            SL
          </text>
          
          {/* Volume columns: Cases, Auto% */}
          <text 
            x={CONFIG.margin.left + summaryStartX + hsPillW + slPillW + 8 + volBarW / 2 + volLabelW / 2} 
            y={CONFIG.headerRow2Y}
            fontSize="9" fontWeight="500" fill="#868e96"
            textAnchor="middle" dominantBaseline="middle"
          >
            Cases
          </text>
          <text 
            x={CONFIG.margin.left + summaryStartX + hsPillW + slPillW + volBarW + volLabelW + 16 + donutW / 2 + pctLabelW / 2} 
            y={CONFIG.headerRow2Y}
            fontSize="9" fontWeight="500" fill="#868e96"
            textAnchor="middle" dominantBaseline="middle"
          >
            %
          </text>
          
          {/* Automated breakdown columns: Tot, Rev, Distribution */}
          <text x={CONFIG.margin.left + section1End + sectionGap + cellW / 2} y={CONFIG.headerRow2Y} fontSize="9" fontWeight="500" fill="#5a7a85" textAnchor="middle" dominantBaseline="middle">Tot</text>
          <text x={CONFIG.margin.left + section1End + sectionGap + cellW + cellGap + cellW / 2} y={CONFIG.headerRow2Y} fontSize="9" fontWeight="600" fill="#e65100" textAnchor="middle" dominantBaseline="middle">Rev</text>
          <text x={CONFIG.margin.left + section1End + sectionGap + (cellW + cellGap) * 2 + cellW * 1.5} y={CONFIG.headerRow2Y} fontSize="8" fontWeight="500" fill="#5a7a85" textAnchor="middle" dominantBaseline="middle">Distribution</text>
          
          {/* Manual breakdown columns: Tot, Opp, Distribution (fingerprint) */}
          <text x={CONFIG.margin.left + section2End + sectionGap + cellW / 2} y={CONFIG.headerRow2Y} fontSize="9" fontWeight="500" fill="#8B7060" textAnchor="middle" dominantBaseline="middle">Tot</text>
          <text x={CONFIG.margin.left + section2End + sectionGap + cellW + cellGap + cellW / 2} y={CONFIG.headerRow2Y} fontSize="9" fontWeight="600" fill="#7e57c2" textAnchor="middle" dominantBaseline="middle">Opp</text>
          <text x={CONFIG.margin.left + section2End + sectionGap + (cellW + cellGap) * 2 + cellW * 1.5} y={CONFIG.headerRow2Y} fontSize="8" fontWeight="500" fill="#8B7060" textAnchor="middle" dominantBaseline="middle">Distribution</text>
          
          {/* Vertical dividers */}
          <line 
            x1={CONFIG.margin.left + plotWidth + CONFIG.gapWidth / 2}
            y1={4} y2={CONFIG.headerHeight - 4}
            x2={CONFIG.margin.left + plotWidth + CONFIG.gapWidth / 2}
            stroke="rgba(0,0,0,0.08)" strokeWidth={1} strokeDasharray="2,2"
          />
          <line 
            x1={CONFIG.margin.left + section1End + sectionGap / 2}
            y1={4} y2={CONFIG.headerHeight - 4}
            x2={CONFIG.margin.left + section1End + sectionGap / 2}
            stroke="rgba(0,0,0,0.08)" strokeWidth={1} strokeDasharray="2,2"
          />
          <line 
            x1={CONFIG.margin.left + section2End + sectionGap / 2}
            y1={4} y2={CONFIG.headerHeight - 4}
            x2={CONFIG.margin.left + section2End + sectionGap / 2}
            stroke="rgba(0,0,0,0.08)" strokeWidth={1} strokeDasharray="2,2"
          />
        </svg>
        </div>
      )}
      
      {/* SVG Body - scrollable vertically, overlay scrollbar to not affect width */}
      <div 
        style={{ 
          flex: 1, 
          overflowY: 'auto', 
          overflowX: 'hidden', 
          minHeight: 0,
          // Use scrollbar-gutter to reserve space and keep alignment with header
          scrollbarGutter: 'stable',
        }}
      >
        <svg ref={svgRef} style={{ display: 'block', width: '100%' }} />
      </div>
      
      {/* Bottom Info Bar */}
      <div 
        className="info-bar"
        style={{
          height: '32px',
          minHeight: '32px',
          background: '#f8f9fa',
          borderTop: '1px solid #e9ecef',
          display: 'flex',
          alignItems: 'center',
          justifyContent: 'space-between',
          padding: '0 12px',
          fontSize: '11px',
          fontFamily: 'Inter, sans-serif',
          color: '#495057',
          flexShrink: 0,
        }}
      >
        {/* Hover info, external hint, or default message */}
        <div style={{ display: 'flex', alignItems: 'center', gap: '12px' }}>
          {hoverInfo?.fingerprintBar ? (
            // Fingerprint bar hover info
            <>
              <span style={{ fontWeight: 600, color: '#333' }}>
                {hoverInfo.hs} — {hoverInfo.sl}
              </span>
              <span style={{ color: '#666' }}>|</span>
              <span style={{ 
                padding: '2px 8px', 
                borderRadius: '4px', 
                background: 'rgba(126, 87, 194, 0.1)',
                color: '#7e57c2',
                fontWeight: 600,
              }}>
                {hoverInfo.barLabel}
              </span>
              <span style={{ 
                fontFamily: 'monospace', 
                fontSize: '10px', 
                color: '#666',
                padding: '1px 6px',
                background: '#f0f0f0',
                borderRadius: '3px',
              }}>
                {hoverInfo.barShort}
              </span>
              <span style={{ fontWeight: 500 }}>
                {fmt(hoverInfo.barValue)} cases
              </span>
              <span style={{ color: '#666' }}>
                ({hoverInfo.barPct}% of manual)
              </span>
              {hoverInfo.isClickable && (
                <span style={{ color: '#7e57c2', fontWeight: 500 }}>
                  ← Click to explore
                </span>
              )}
            </>
          ) : hoverInfo?.isClickable ? (
            // Cell hover info
            <>
              <span style={{ fontWeight: 600, color: '#333' }}>
                {hoverInfo.hs} — {hoverInfo.sl}
              </span>
              <span style={{ color: '#666' }}>|</span>
              <span style={{ 
                padding: '2px 8px', 
                borderRadius: '4px', 
                background: hoverInfo.cellLabel?.includes('Manual') ? 'rgba(126, 87, 194, 0.1)' : 'rgba(51, 107, 127, 0.1)',
                color: hoverInfo.cellLabel?.includes('Manual') ? '#7e57c2' : '#336B7F',
                fontWeight: 500,
              }}>
                {hoverInfo.cellLabel}: {fmt(hoverInfo.cellValue)}
              </span>
              <span style={{ color: '#666' }}>
                ({((hoverInfo.cellValue / hoverInfo.total) * 100).toFixed(1)}% of total)
              </span>
              <span style={{ color: '#7e57c2', fontWeight: 500 }}>
                ← Click to explore codesets
              </span>
            </>
          ) : hoverInfo?.date ? (
            // Batch hover info with breakdown
            <>
              <span style={{ fontWeight: 600, color: '#333' }}>
                {hoverInfo.hs} — {hoverInfo.sl}
              </span>
              <span style={{ color: '#666' }}>
                {formatDate(hoverInfo.date)}
              </span>
              <span style={{ color: '#666' }}>|</span>
              <span>{fmt(hoverInfo.total)} cases</span>
              <span style={{ color: '#666' }}>|</span>
              <span style={{ color: CONFIG.colors.donutAuto }}>●</span>
              <span>Auto: {fmt(hoverInfo.autoCount)}</span>
              <span style={{ fontSize: '10px', color: '#888' }}>
                ({fmt(hoverInfo.autoFull)} full / {fmt(hoverInfo.autoPartial)} part / {fmt(hoverInfo.autoMiss)} miss)
              </span>
              <span style={{ color: '#666' }}>|</span>
              <span style={{ color: CONFIG.colors.donutManual }}>●</span>
              <span>Manual: {fmt(hoverInfo.total - hoverInfo.autoCount)}</span>
              <span style={{ fontSize: '10px', color: '#888' }}>
                ({fmt(hoverInfo.manualFull)} full / {fmt(hoverInfo.manualPartial)} part / {fmt(hoverInfo.manualMiss)} miss)
              </span>
            </>
          ) : externalHint ? (
            <span style={{ color: '#7e57c2', fontWeight: 500 }}>
              {externalHint}
            </span>
          ) : (
            <span style={{ color: '#888' }}>
              Select batches in timeline · Click breakdown cells to explore codesets
            </span>
          )}
        </div>
        
        {/* Legend */}
        <div style={{ display: 'flex', alignItems: 'center', gap: '12px', fontSize: '11px', color: '#666' }}>
          <span style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
            <span style={{ 
              width: '8px', 
              height: '8px', 
              borderRadius: '50%', 
              background: CONFIG.colors.baseChain 
            }}></span>
            All batches
          </span>
          <span style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
            <span style={{ 
              width: '8px', 
              height: '8px', 
              borderRadius: '50%', 
              background: CONFIG.colors.selectedChain 
            }}></span>
            Selected
          </span>
          <span style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
            <span style={{ 
              width: '8px', 
              height: '8px', 
              borderRadius: '50%', 
              background: CONFIG.colors.donutAuto 
            }}></span>
            Automated
          </span>
          <span style={{ display: 'flex', alignItems: 'center', gap: '4px' }}>
            <span style={{ 
              width: '8px', 
              height: '8px', 
              borderRadius: '50%', 
              background: CONFIG.colors.donutManual,
            }}></span>
            <span style={{ color: '#8B6F61' }}>Manual</span>
          </span>
        </div>
      </div>
    </div>
  );
}

