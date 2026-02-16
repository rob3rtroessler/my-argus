/**
 * MiniFingerprint Component
 * 
 * Compact 8-bar fingerprint visualization showing match category distribution.
 * Used in collapsed module rows for quick visual scanning.
 * 
 * @module feedback-loop/components/charts/MiniFingerprint
 */

import React, { useMemo } from 'react';
import { COLORS, FINGERPRINT_BARS } from '../../constants/ingestionConfig';

/**
 * Mini fingerprint - compact 8-bar distribution
 * 
 * @param {Object} props
 * @param {Object} props.data - Object with 8 category counts
 * @param {'auto'|'manual'} props.type - Type determines color scheme
 * @param {number} props.width - Total width in pixels
 * @param {number} props.height - Height in pixels
 * @param {Function} props.onBarClick - Click handler for individual bars
 * @param {string} props.className - Additional CSS class
 */
export default function MiniFingerprint({
  data,
  type = 'auto',
  width = 48,
  height = 12,
  onBarClick,
  className = '',
}) {
  const bars = FINGERPRINT_BARS[type];
  
  // Calculate bar widths based on values
  const barData = useMemo(() => {
    const total = bars.reduce((sum, bar) => sum + (data[bar.key] || 0), 0);
    if (total === 0) return bars.map(bar => ({ ...bar, value: 0, pct: 0 }));
    
    return bars.map(bar => ({
      ...bar,
      value: data[bar.key] || 0,
      pct: ((data[bar.key] || 0) / total) * 100,
    }));
  }, [data, bars]);
  
  // Calculate bar widths (minimum 1px if value > 0)
  const barWidth = (width - 7) / 8; // 8 bars with 7 gaps of 1px
  
  // Determine colors based on type
  const getBarColor = (bar, isHovered) => {
    if (type === 'auto') {
      // Auto: perfect = grey (no action), non-perfect = orange (revision)
      return bar.isPerfect ? '#d0d0d0' : (isHovered ? '#ff7043' : COLORS.revision);
    } else {
      // Manual: perfect = purple (opportunity), non-perfect = grey
      return bar.isPerfect ? (isHovered ? '#9575cd' : COLORS.purple) : '#d0d0d0';
    }
  };
  
  const maxValue = Math.max(...barData.map(b => b.value), 1);
  
  return (
    <svg 
      width={width} 
      height={height} 
      className={`mini-fingerprint ${className}`}
      style={{ display: 'block' }}
    >
      {barData.map((bar, i) => {
        const barHeight = bar.value > 0 
          ? Math.max(2, (bar.value / maxValue) * height)
          : 0;
        const x = i * (barWidth + 1);
        const y = height - barHeight;
        
        return (
          <rect
            key={bar.key}
            x={x}
            y={y}
            width={barWidth}
            height={barHeight}
            fill={getBarColor(bar, false)}
            rx={1}
            style={{ 
              cursor: onBarClick ? 'pointer' : 'default',
              transition: 'fill 0.15s ease',
            }}
            onClick={() => onBarClick?.(bar)}
          >
            <title>{`${bar.label}: ${bar.value.toLocaleString()} (${bar.pct.toFixed(1)}%)`}</title>
          </rect>
        );
      })}
    </svg>
  );
}

/**
 * Full-size fingerprint with labels (for expanded view or summary panel)
 */
export function FullFingerprint({
  data,
  type = 'auto',
  width = 160,
  height = 24,
  showLabels = false,
  onBarClick,
  highlightedBar = null,
  className = '',
}) {
  const bars = FINGERPRINT_BARS[type];
  
  // Calculate bar data
  const barData = useMemo(() => {
    const total = bars.reduce((sum, bar) => sum + (data[bar.key] || 0), 0);
    if (total === 0) return bars.map(bar => ({ ...bar, value: 0, pct: 0 }));
    
    return bars.map(bar => ({
      ...bar,
      value: data[bar.key] || 0,
      pct: ((data[bar.key] || 0) / total) * 100,
    }));
  }, [data, bars]);
  
  const barWidth = (width - 14) / 8; // 8 bars with gaps
  const maxValue = Math.max(...barData.map(b => b.value), 1);
  const barAreaHeight = showLabels ? height - 10 : height;
  
  const getBarColor = (bar, isHighlighted) => {
    if (type === 'auto') {
      if (isHighlighted) return '#ff5722';
      return bar.isPerfect ? '#bdbdbd' : COLORS.revision;
    } else {
      if (isHighlighted) return '#673ab7';
      return bar.isPerfect ? COLORS.purple : '#bdbdbd';
    }
  };
  
  return (
    <svg 
      width={width} 
      height={height} 
      className={`full-fingerprint ${className}`}
      style={{ display: 'block' }}
    >
      {barData.map((bar, i) => {
        const barHeight = bar.value > 0 
          ? Math.max(3, (bar.value / maxValue) * barAreaHeight)
          : 0;
        const x = i * (barWidth + 2);
        const y = barAreaHeight - barHeight;
        const isHighlighted = highlightedBar === bar.key;
        
        return (
          <g key={bar.key}>
            <rect
              x={x}
              y={y}
              width={barWidth}
              height={barHeight}
              fill={getBarColor(bar, isHighlighted)}
              rx={2}
              stroke={isHighlighted ? '#333' : 'none'}
              strokeWidth={isHighlighted ? 1 : 0}
              style={{ 
                cursor: onBarClick ? 'pointer' : 'default',
                transition: 'all 0.15s ease',
              }}
              onClick={() => onBarClick?.(bar)}
            >
              <title>{`${bar.label}: ${bar.value.toLocaleString()} (${bar.pct.toFixed(1)}%)`}</title>
            </rect>
            {showLabels && (
              <text
                x={x + barWidth / 2}
                y={height - 1}
                textAnchor="middle"
                fontSize={7}
                fill="#999"
              >
                {bar.pct > 5 ? `${bar.pct.toFixed(0)}%` : ''}
              </text>
            )}
          </g>
        );
      })}
    </svg>
  );
}

