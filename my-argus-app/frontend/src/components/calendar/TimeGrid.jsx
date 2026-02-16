import React, { useMemo } from 'react';
import TimeBlock from './TimeBlock';

/**
 * TimeGrid
 * 
 * A single day's time grid showing hours and positioned events/blocks.
 * Motion-style vertical timeline.
 */
const TimeGrid = ({ 
  date, 
  items = [], 
  buckets = [],
  startHour = 6, 
  endHour = 22,
  hourHeight = 60,
  onItemClick,
  isToday = false,
}) => {
  // Generate hour markers
  const hours = useMemo(() => {
    const h = [];
    for (let i = startHour; i <= endHour; i++) {
      h.push(i);
    }
    return h;
  }, [startHour, endHour]);

  // Current time indicator position
  const now = new Date();
  const currentTimeTop = useMemo(() => {
    if (!isToday) return null;
    const minutes = now.getHours() * 60 + now.getMinutes();
    if (minutes < startHour * 60 || minutes > endHour * 60) return null;
    return ((minutes - startHour * 60) / 60) * hourHeight;
  }, [isToday, now, startHour, endHour, hourHeight]);

  // Get bucket/scope for an item (supports both bucketId and scopeId)
  const getBucket = (item) => {
    const id = item.bucketId || item.scopeId;
    return buckets.find(b => b.id === id || b.bucketId === id);
  };

  // Detect overlapping items and calculate positions
  const positionedItems = useMemo(() => {
    if (!items.length) return [];

    // Sort by start time
    const sorted = [...items].sort((a, b) => new Date(a.start) - new Date(b.start));
    
    // Group overlapping items
    const columns = [];
    sorted.forEach(item => {
      const itemStart = new Date(item.start).getTime();
      const itemEnd = new Date(item.end).getTime();
      
      // Find a column where this item doesn't overlap
      let placed = false;
      for (let col = 0; col < columns.length; col++) {
        const lastInCol = columns[col][columns[col].length - 1];
        const lastEnd = new Date(lastInCol.end).getTime();
        
        if (itemStart >= lastEnd) {
          columns[col].push(item);
          placed = true;
          break;
        }
      }
      
      if (!placed) {
        columns.push([item]);
      }
    });

    // Calculate width and left position for each item
    const totalCols = columns.length;
    const result = [];
    
    columns.forEach((col, colIndex) => {
      col.forEach(item => {
        result.push({
          ...item,
          style: {
            left: `${(colIndex / totalCols) * 100}%`,
            width: `${(1 / totalCols) * 100 - 1}%`,
          }
        });
      });
    });

    return result;
  }, [items]);

  const gridHeight = (endHour - startHour + 1) * hourHeight;

  return (
    <div className="time-grid" style={{ height: `${gridHeight}px` }}>
      {/* Hour lines */}
      <div className="time-grid-hours">
        {hours.map(hour => (
          <div 
            key={hour} 
            className="time-grid-hour"
            style={{ height: `${hourHeight}px` }}
          />
        ))}
      </div>

      {/* Items container */}
      <div className="time-grid-items">
        {positionedItems.map(item => (
          <TimeBlock
            key={item.id}
            item={item}
            bucket={getBucket(item)}
            startHour={startHour}
            hourHeight={hourHeight}
            onClick={onItemClick}
            style={item.style}
          />
        ))}
      </div>

      {/* Current time indicator */}
      {currentTimeTop !== null && (
        <div 
          className="current-time-indicator"
          style={{ top: `${currentTimeTop}px` }}
        >
          <div className="current-time-dot"></div>
          <div className="current-time-line"></div>
        </div>
      )}
    </div>
  );
};

export default TimeGrid;
