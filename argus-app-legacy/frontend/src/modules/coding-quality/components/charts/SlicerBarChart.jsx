import React, { useEffect, useRef, useState } from 'react';
import * as d3 from 'd3';
import { getStackColor } from '../../utils/slicerDataProcessor';

// CMX Purple for selection highlight
const CMX_PURPLE = '#6f42c1';
const CMX_PURPLE_LIGHT = '#e8dff5';

// Height for info bar at bottom
const INFO_BAR_HEIGHT = 32;

const SlicerBarChart = ({ 
    data, 
    config, 
    width, 
    height, 
    onSelectionChange,  // For individual stack clicks
    onRowSelection,     // For Y-axis label clicks (select entire row)
    selectedStacks = new Set() 
}) => {
    const svgRef = useRef(null);
    const containerRef = useRef(null);
    const legendTooltipRef = useRef(null);
    
    // State for hover info (displayed in bottom info bar)
    const [hoverInfo, setHoverInfo] = useState(null);
    
    // Helper to check if a row has any selected stacks
    const isRowSelected = (yKey) => {
        for (let id of selectedStacks) {
            if (id.startsWith(`${yKey}|`)) return true;
        }
        return false;
    };

    // Margins - reduced right margin since legend is now compact
    const margin = { top: 10, right: 24, bottom: 30, left: 150 };
    const innerWidth = Math.max(0, width - margin.left - margin.right);
    
    // Standard bar height and dynamic height calculation
    const BAR_HEIGHT = 20;
    const PADDING = 5; // Padding between bars
    const ROW_HEIGHT = BAR_HEIGHT + PADDING;
    
    // Calculate required height based on data
    const requiredInnerHeight = data.length * ROW_HEIGHT;
    const requiredHeight = requiredInnerHeight + margin.top + margin.bottom;
    
    // Use the larger of: available container height OR required data height (enables scroll)
    const innerHeight = Math.max(Math.max(0, height - margin.top - margin.bottom), requiredInnerHeight);
    const svgHeight = requiredHeight > height ? requiredHeight : height;

    // Helper to get category priority for sorting
    const getCategoryPriority = (key) => {
        if (!key) return 3;
        const lower = key.toLowerCase();
        if (lower === 'ideal') return 0; // TP - first
        if (lower.startsWith('added:')) return 1; // FN - second
        return 2; // FP - last
    };

    // Get unique stack keys for the legend (sorted for assessment stacking)
    const stackKeys = React.useMemo(() => {
        if (!data || data.length === 0) return [];
        let keys = Array.from(new Set(data.flatMap(d => Object.keys(d.stacks))));
        
        // Sort for assessment stacking: TP → FN → FP
        if (config.stackBy === 'assessment' || config.stackBy === 'newCategory') {
            keys = keys.sort((a, b) => {
                const priorityA = getCategoryPriority(a);
                const priorityB = getCategoryPriority(b);
                if (priorityA !== priorityB) return priorityA - priorityB;
                return a.localeCompare(b);
            });
        }
        
        return keys;
    }, [data, config.stackBy]);

    useEffect(() => {
        if (!data || data.length === 0 || !svgRef.current) {
             return;
        }

        const svg = d3.select(svgRef.current);
        
        // --- Calculate Dynamic Height ---
        const BAR_HEIGHT = 20;
        const PADDING = 5; // Padding between bars
        const ROW_HEIGHT = BAR_HEIGHT + PADDING;
        
        // Use data length to determine height
        const requiredInnerHeight = data.length * ROW_HEIGHT;
        const requiredHeight = requiredInnerHeight + margin.top + margin.bottom;

        const dynamicInnerHeight = requiredInnerHeight; // Use full required height for scrolling
        const dynamicSvgHeight = requiredHeight;

        // --- Scales ---
        const yKeys = data.map(d => d.yKey);
        const yScale = d3.scaleBand()
            .domain(yKeys)
            .range([0, dynamicInnerHeight])
            .padding(0.2);

        const maxX = d3.max(data, d => d.total) || 0;
        const xScale = d3.scaleLinear()
            .domain([0, maxX])
            .range([0, innerWidth])
            .nice();

        // --- Stacking ---
        // Collect all unique stack keys across all groups
        let sortedStackKeys = Array.from(new Set(data.flatMap(d => Object.keys(d.stacks))));
        
        // Sort stack keys for assessment stacking: TP first, then FN, then FP
        if (config.stackBy === 'assessment' || config.stackBy === 'newCategory') {
            sortedStackKeys = sortedStackKeys.sort((a, b) => {
                const priorityA = getCategoryPriority(a);
                const priorityB = getCategoryPriority(b);
                if (priorityA !== priorityB) return priorityA - priorityB;
                return a.localeCompare(b);
            });
        }
        
        // Transform data for d3.stack()
        // Input: [{ yKey: 'A', stacks: { 'S1': 10, 'S2': 5 }, ... }]
        // Output: [{ yKey: 'A', 'S1': 10, 'S2': 5, ... }]
        const stackData = data.map(d => {
            const row = { yKey: d.yKey, ...d };
            sortedStackKeys.forEach(k => {
                row[k] = d.stacks[k]?.count || 0;
            });
            return row;
        });

        const stackGenerator = d3.stack()
            .keys(sortedStackKeys)
            .value((d, key) => d[key]);
        
        const layers = stackGenerator(stackData);

        // --- Drawing ---
        
        // Update SVG height
        svg.attr('height', dynamicSvgHeight);

        // 1. Axes
        const xAxis = d3.axisBottom(xScale).ticks(5);
        const yAxis = d3.axisLeft(yScale).tickSize(0).tickPadding(10);

        // X-Axis
        svg.select('.x-axis')
            .attr('transform', `translate(0, ${dynamicInnerHeight})`)
            .transition().duration(150)
            .call(xAxis);

        // Y-Axis with Clickable Pills
        const yAxisGroup = svg.select('.y-axis');
        
        // Apply transition for smooth axis update
        yAxisGroup.transition().duration(150).call(yAxis);
            
        // Select text elements from the SELECTION (not transition) for event binding
        yAxisGroup.selectAll('text')
            .style('font-size', '11px')
            .style('font-family', 'Inter, sans-serif')
            .text(d => d.length > 20 ? d.substring(0, 18) + '...' : d) // Truncate labels
            .style('cursor', 'pointer')
            .each(function(d) {
                const yKey = d;
                const rowSelected = isRowSelected(yKey);
                
                // Wrap text in a pill background
                const bbox = this.getBBox();
                const padding = 4;
                
                // Remove old rect if exists
                d3.select(this.parentNode).select('rect.pill-bg').remove();
                
                d3.select(this.parentNode).insert('rect', 'text')
                    .attr('class', 'pill-bg')
                    .attr('x', bbox.x - padding)
                    .attr('y', bbox.y - 1)
                    .attr('width', bbox.width + (padding * 2))
                    .attr('height', bbox.height + 2)
                    .attr('rx', 4)
                    .attr('fill', rowSelected ? CMX_PURPLE_LIGHT : '#e9ecef')
                    .style('cursor', 'pointer')
                    .style('transition', 'fill 0.15s ease');
                
                // Set text color based on selection
                d3.select(this)
                    .style('fill', rowSelected ? CMX_PURPLE : '#495057')
                    .style('font-weight', rowSelected ? '600' : '400');
            });
        
        // Add hover and click events to the tick groups (parent of text and rect)
        yAxisGroup.selectAll('.tick')
            .style('cursor', 'pointer')
            .on('mouseenter', function(event) {
                const rect = d3.select(this).select('rect.pill-bg');
                const text = d3.select(this).select('text');
                const yKey = text.datum();
                const rowSelected = isRowSelected(yKey);
                
                // Hover effect: lighter shade
                rect.attr('fill', rowSelected ? CMX_PURPLE : '#d6d8db');
                if (rowSelected) {
                    text.style('fill', '#fff');
                }
                
                // Update info bar with row summary
                const rowData = data.find(r => r.yKey === yKey);
                if (rowData) {
                    const caseCount = rowData.caseIds?.size || 0;
                    setHoverInfo({
                        type: 'row',
                        label: yKey,
                        total: rowData.total,
                        cases: caseCount,
                        stacks: rowData.stacks
                    });
                }
            })
            .on('mouseleave', function(event) {
                const rect = d3.select(this).select('rect.pill-bg');
                const text = d3.select(this).select('text');
                const yKey = text.datum();
                const rowSelected = isRowSelected(yKey);
                
                // Restore default
                rect.attr('fill', rowSelected ? CMX_PURPLE_LIGHT : '#e9ecef');
                text.style('fill', rowSelected ? CMX_PURPLE : '#495057');
                
                setHoverInfo(null);
            })
            .on('click', function(event, d) {
                event.stopPropagation();
                const yKey = d3.select(this).select('text').datum();
                const rowData = data.find(r => r.yKey === yKey);
                if (rowData && onRowSelection) {
                    // Collect all stack IDs for this row
                    const rowStackIds = new Set();
                    Object.keys(rowData.stacks).forEach(stackKey => {
                        rowStackIds.add(`${yKey}|${stackKey}`);
                    });
                    onRowSelection(rowStackIds);
                }
            });

        // 2. Bars
        const layerGroups = svg.select('.bars')
            .selectAll('g.layer')
            .data(layers, d => d.key);

        layerGroups.exit().remove();

        const layerGroupsEnter = layerGroups.enter()
            .append('g')
            .attr('class', 'layer');

        const layerGroupsMerge = layerGroupsEnter.merge(layerGroups)
            .attr('fill', d => getStackColor(d.key, config.stackBy));

        const rects = layerGroupsMerge.selectAll('rect')
            .data(d => d, d => d.data.yKey);

        rects.exit().remove();

        const rectsEnter = rects.enter()
            .append('rect')
            .attr('y', d => yScale(d.data.yKey))
            .attr('x', d => xScale(d[0]))
            .attr('height', yScale.bandwidth())
            .attr('width', 0) // Animate from 0 width
            .attr('stroke', '#fff')
            .attr('stroke-width', 0.5)
            .style('cursor', 'pointer');

        // Update + Enter - fast transition for snappy UX
        rectsEnter.merge(rects)
            .transition().duration(150)
            .attr('y', d => yScale(d.data.yKey))
            .attr('x', d => xScale(d[0]))
            .attr('width', d => Math.max(0, xScale(d[1]) - xScale(d[0])))
            .attr('height', yScale.bandwidth())
            // Apply opacity based on selection state
            .style('opacity', function(d) {
                const yKey = d.data.yKey;
                const stackKey = d3.select(this.parentNode).datum().key;
                const id = `${yKey}|${stackKey}`;
                
                // No selection = default opacity for all
                if (selectedStacks.size === 0) return 0.8;
                
                // Highlight selected, dim unselected
                return selectedStacks.has(id) ? 1.0 : 0.2;
            });

        // --- Interaction: Hover + Click on Bars ---
        const allRects = rectsEnter.merge(rects);
        
        allRects
            .on('mouseenter', function(event, d) {
                const yKey = d.data.yKey;
                const stackKey = d3.select(this.parentNode).datum().key;
                
                // Dim all bars except the hovered one
                allRects.style('opacity', function(otherD) {
                    const otherYKey = otherD.data.yKey;
                    const otherStackKey = d3.select(this.parentNode).datum().key;
                    const otherId = `${otherYKey}|${otherStackKey}`;
                    
                    const hoveredId = `${yKey}|${stackKey}`;
                    
                    // If this is the hovered bar
                    if (otherId === hoveredId) return 1.0;
                    
                    // If there's an active selection
                    if (selectedStacks.size > 0) {
                        return selectedStacks.has(otherId) ? 0.5 : 0.1;
                    }
                    
                    // No selection - just dim non-hovered
                    return 0.4;
                });
                
                // Update info bar
                const rowData = data.find(r => r.yKey === yKey);
                if (rowData && rowData.stacks[stackKey]) {
                    const stackData = rowData.stacks[stackKey];
                    const count = stackData.count || 0;
                    const caseCount = stackData.caseIds?.size || 0;
                    const percentage = rowData.total > 0 ? ((count / rowData.total) * 100).toFixed(1) : 0;
                    
                    setHoverInfo({
                        type: 'stack',
                        label: yKey,
                        stackKey,
                        count,
                        cases: caseCount,
                        percentage,
                        color: getStackColor(stackKey, config.stackBy)
                    });
                }
            })
            .on('mouseleave', function() {
                // Restore opacity based on selection state
                allRects.style('opacity', function(d) {
                    const yKey = d.data.yKey;
                    const stackKey = d3.select(this.parentNode).datum().key;
                    const id = `${yKey}|${stackKey}`;
                    
                    if (selectedStacks.size === 0) return 0.8;
                    return selectedStacks.has(id) ? 1.0 : 0.2;
                });
                
                setHoverInfo(null);
            })
            .on('click', function(event, d) {
                event.stopPropagation();
                const yKey = d.data.yKey;
                const stackKey = d3.select(this.parentNode).datum().key;
                const id = `${yKey}|${stackKey}`;
                if (onSelectionChange) {
                    onSelectionChange(id);
                }
            });

        // Clear old D3 legend (we use React-based legend now)
            svg.select('.legend').selectAll('*').remove();

    }, [data, config, width, height, selectedStacks, onSelectionChange, onRowSelection, setHoverInfo]);

    // Helper to abbreviate long stack labels
    const abbreviateLabel = (label) => {
        if (!label) return '?';
        // Handle common patterns
        if (label.toLowerCase() === 'ideal') return '✓';
        if (label.toLowerCase().startsWith('added:')) return '+';
        if (label.toLowerCase().startsWith('removed:')) return '−';
        if (label.toLowerCase().includes('wrong')) return '✗';
        if (label === 'ICD') return 'I';
        if (label === 'CPT') return 'C';
        if (label === 'MOD') return 'M';
        // Default: first 2 chars
        return label.substring(0, 2);
    };
    
    // Classify assessment labels into semantic categories
    const classifyAssessment = (label) => {
        if (!label) return 'fp';
        const lower = label.toLowerCase();
        if (lower === 'ideal') return 'tp';
        if (lower.startsWith('added:')) return 'fn';
        return 'fp'; // Removed, Wrong, etc.
    };
    
    // Semantic legend items for assessment stacking
    const ASSESSMENT_LEGEND = [
        { key: 'tp', label: 'True Positive', abbrev: 'TP', color: '#28a745', description: 'Correct codes (Ideal)' },
        { key: 'fn', label: 'False Negative', abbrev: 'FN', color: '#ffc107', description: 'Missing codes (Added)' },
        { key: 'fp', label: 'False Positive', abbrev: 'FP', color: '#dc3545', description: 'Incorrect codes (Removed/Wrong)' }
    ];
    
    // Check if we should use semantic legend (for assessment-based stacking)
    const useSemanticLegend = config.stackBy === 'assessment' || config.stackBy === 'newCategory';
    
    // Get which semantic categories are actually present in data
    const presentCategories = React.useMemo(() => {
        if (!useSemanticLegend) return new Set();
        const categories = new Set();
        stackKeys.forEach(key => {
            categories.add(classifyAssessment(key));
        });
        return categories;
    }, [stackKeys, useSemanticLegend]);

    return (
        <div ref={containerRef} style={{ 
            width: '100%', 
            height: '100%', 
            position: 'relative', 
            display: 'flex', 
            flexDirection: 'column',
            overflow: 'hidden'
        }}>
            {/* Compact Legend Bar */}
            {config.stackBy !== 'none' && stackKeys.length > 0 && (
                <div style={{
                    display: 'flex',
                    alignItems: 'center',
                    justifyContent: 'center',
                    gap: '6px',
                    padding: '4px 8px',
                    borderBottom: '1px solid #e9ecef',
                    background: 'rgba(254, 110, 78, 0.05)',
                    flexShrink: 0,
                    minHeight: '24px'
                }}>
                    <span style={{ fontSize: '0.55rem', color: '#6c757d', textTransform: 'uppercase', letterSpacing: '0.3px', whiteSpace: 'nowrap' }}>
                        Colored by <span style={{ fontWeight: 600, color: '#495057' }}>
                            {config.stackBy === 'codeType' ? 'Code Type' : 
                             config.stackBy === 'assessment' ? 'Assessment' : 
                             config.stackBy === 'severity' ? 'Severity' : 
                             config.stackBy}
                        </span>:
                    </span>
                    {useSemanticLegend ? (
                        // Semantic TP/FN/FP legend for assessment stacking
                        <>
                            {ASSESSMENT_LEGEND.filter(item => presentCategories.has(item.key)).map(item => (
                                <div
                                    key={item.key}
                                    style={{
                                        display: 'flex',
                                        alignItems: 'center',
                                        gap: '3px',
                                        padding: '2px 5px',
                                        borderRadius: '3px',
                                        background: '#fff',
                                        border: '1px solid #e9ecef',
                                        cursor: 'default'
                                    }}
                                    title={item.description}
                                >
                                    <span style={{
                                        width: '8px',
                                        height: '8px',
                                        borderRadius: '2px',
                                        background: item.color,
                                        flexShrink: 0
                                    }} />
                                    <span style={{
                                        fontSize: '9px',
                                        fontWeight: '500',
                                        color: '#495057'
                                    }}>
                                        {item.abbrev}
                                    </span>
                                </div>
                            ))}
                        </>
                    ) : (
                        // Regular legend for other stack types - compact
                        <>
                            {stackKeys.map(key => (
                                <div
                                    key={key}
                                    style={{
                                        display: 'flex',
                                        alignItems: 'center',
                                        gap: '3px',
                                        padding: '2px 5px',
                                        borderRadius: '3px',
                                        background: '#fff',
                                        border: '1px solid #e9ecef',
                                        cursor: 'default'
                                    }}
                                    title={key}
                                >
                                    <span style={{
                                        width: '8px',
                                        height: '8px',
                                        borderRadius: '2px',
                                        background: getStackColor(key, config.stackBy),
                                        flexShrink: 0
                                    }} />
                                    <span style={{
                                        fontSize: '9px',
                                        fontWeight: '500',
                                        color: '#495057'
                                    }}>
                                        {abbreviateLabel(key)}
                                    </span>
                                </div>
                            ))}
                        </>
                    )}
                </div>
            )}
            
            {/* Chart Area (scrollable) */}
            <div style={{ flex: 1, overflowY: 'auto', overflowX: 'hidden', minHeight: 0 }}>
            <svg 
                ref={svgRef} 
                width={width} 
                height={svgHeight} 
                style={{ overflow: 'visible', display: 'block' }}
            >
                <g transform={`translate(${margin.left}, ${margin.top})`}>
                    <g className="x-axis" />
                    <g className="y-axis" />
                    <g className="bars" />
                    <g className="legend" />
                </g>
            </svg>
            </div>
            
            {/* Info Bar (fixed at bottom) */}
            <div style={{
                height: `${INFO_BAR_HEIGHT}px`,
                borderTop: '1px solid #e9ecef',
                background: '#f8f9fa',
                display: 'flex',
                alignItems: 'center',
                padding: '0 12px',
                fontSize: '11px',
                fontFamily: 'Inter, sans-serif',
                color: '#495057',
                flexShrink: 0,
                gap: '8px',
                overflow: 'hidden'
            }}>
                {hoverInfo ? (
                    hoverInfo.type === 'stack' ? (
                        <>
                            {/* Semantic badge for assessment stacking */}
                            {useSemanticLegend && (() => {
                                const category = classifyAssessment(hoverInfo.stackKey);
                                const legendItem = ASSESSMENT_LEGEND.find(l => l.key === category);
                                return legendItem ? (
                                    <span style={{
                                        display: 'inline-flex',
                                        alignItems: 'center',
                                        gap: '4px',
                                        padding: '2px 6px',
                                        borderRadius: '3px',
                                        background: legendItem.color,
                                        color: category === 'fn' ? '#212529' : '#fff',
                                        fontWeight: '700',
                                        fontSize: '10px',
                                        letterSpacing: '0.5px',
                                        flexShrink: 0
                                    }}>
                                        {legendItem.abbrev}
                                    </span>
                                ) : null;
                            })()}
                            
                            {/* Full assessment label */}
                            <span style={{ 
                                fontWeight: '500',
                                color: '#212529',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap',
                                maxWidth: '200px'
                            }}
                            title={hoverInfo.stackKey}
                            >
                                {hoverInfo.stackKey}
                            </span>
                            
                            <span style={{ color: '#adb5bd' }}>→</span>
                            
                            {/* Row label */}
                            <span style={{ 
                                color: '#6c757d',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap'
                            }}>
                                {hoverInfo.label}
                            </span>
                            
                            {/* Stats */}
                            <span style={{ marginLeft: 'auto', display: 'flex', gap: '12px', color: '#6c757d', flexShrink: 0 }}>
                                <span><strong style={{ color: '#212529' }}>{hoverInfo.count}</strong> <span style={{ fontSize: '10px' }}>({hoverInfo.percentage}%)</span></span>
                                <span><strong style={{ color: '#212529' }}>{hoverInfo.cases}</strong> <span style={{ fontSize: '10px' }}>cases</span></span>
                            </span>
                        </>
                    ) : (
                        <>
                            <span style={{ 
                                fontWeight: '600', 
                                color: '#212529',
                                overflow: 'hidden',
                                textOverflow: 'ellipsis',
                                whiteSpace: 'nowrap'
                            }}>
                                {hoverInfo.label}
                            </span>
                            <span style={{ marginLeft: 'auto', display: 'flex', gap: '12px', color: '#6c757d', flexShrink: 0 }}>
                                <span><strong style={{ color: '#212529' }}>{hoverInfo.total}</strong> <span style={{ fontSize: '10px' }}>total</span></span>
                                <span><strong style={{ color: '#212529' }}>{hoverInfo.cases}</strong> <span style={{ fontSize: '10px' }}>cases</span></span>
                            </span>
                        </>
                    )
                ) : (
                    <span style={{ color: '#adb5bd', fontStyle: 'italic' }}>Hover over bars for details</span>
                )}
            </div>
            
            {/* Legend Tooltip (positioned fixed) */}
            <div 
                ref={legendTooltipRef}
                style={{
                    position: 'fixed',
                    background: 'rgba(33,37,41,0.95)',
                    color: 'white',
                    padding: '4px 8px',
                    borderRadius: '4px',
                    fontSize: '11px',
                    fontFamily: 'Inter, sans-serif',
                    pointerEvents: 'none',
                    opacity: 0,
                    transition: 'opacity 0.15s ease',
                    zIndex: 1000,
                    transform: 'translateX(-50%)',
                    whiteSpace: 'nowrap'
                }}
            />
        </div>
    );
};

export default SlicerBarChart;

