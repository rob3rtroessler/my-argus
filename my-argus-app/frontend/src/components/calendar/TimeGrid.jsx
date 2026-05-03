import React, { useMemo, useState, useRef, useCallback } from 'react';
import TimeBlock from './TimeBlock';

/**
 * TimeGrid
 * 
 * A single day's time grid showing hours and positioned events/blocks.
 * Motion-style vertical timeline with click-drag to create events.
 */
// Parse a datetime string as LOCAL time (not UTC)
const parseLocalTime = (dateStr) => {
  if (!dateStr) return new Date();
  // Remove Z suffix and any timezone offset to treat as local
  const cleaned = String(dateStr).replace(/Z$/, '').replace(/[+-]\d{2}:\d{2}$/, '');
  // Replace space with T for consistent parsing
  const normalized = cleaned.replace(' ', 'T');
  // Parse components manually to ensure local interpretation
  const match = normalized.match(/(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):?(\d{2})?/);
  if (match) {
    const [, year, month, day, hour, min, sec = '0'] = match;
    return new Date(+year, +month - 1, +day, +hour, +min, +sec);
  }
  // Fallback
  return new Date(dateStr);
};

const TimeGrid = ({ 
  date, 
  items = [], 
  buckets = [],
  startHour = 6, 
  endHour = 22,
  hourHeight = 60,
  onItemClick,
  onCreateEvent,
  onItemDrop,
  isToday = false,
}) => {
  // Drag selection state (for creating new events)
  const [isDragging, setIsDragging] = useState(false);
  const [dragStart, setDragStart] = useState(null);
  const [dragEnd, setDragEnd] = useState(null);
  const gridRef = useRef(null);
  
  // Item drag state (for moving existing items)
  const [draggedItem, setDraggedItem] = useState(null);
  const [dragPreview, setDragPreview] = useState(null);
  const [dragOffset, setDragOffset] = useState(0); // Offset from mouse to top of item

  // Convert Y position to time
  const yToTime = useCallback((y) => {
    const minutes = Math.round((y / hourHeight) * 60) + (startHour * 60);
    // Snap to 15-minute intervals
    const snapped = Math.round(minutes / 15) * 15;
    const hours = Math.floor(snapped / 60);
    const mins = snapped % 60;
    return { hours, mins, totalMinutes: snapped };
  }, [hourHeight, startHour]);

  // Format time for display
  const formatTime = (hours, mins) => {
    const h = hours % 12 || 12;
    const ampm = hours < 12 ? 'AM' : 'PM';
    return `${h}:${mins.toString().padStart(2, '0')} ${ampm}`;
  };

  // Handle mouse down - start drag
  const handleMouseDown = (e) => {
    if (e.target.closest('.time-block')) return; // Don't start drag on existing items
    
    const rect = gridRef.current.getBoundingClientRect();
    const y = e.clientY - rect.top;
    const time = yToTime(y);
    
    setIsDragging(true);
    setDragStart({ y, time });
    setDragEnd({ y, time });
  };

  // Handle mouse move - update selection
  const handleMouseMove = (e) => {
    if (!isDragging) return;
    
    const rect = gridRef.current.getBoundingClientRect();
    const y = Math.max(0, Math.min(e.clientY - rect.top, rect.height));
    const time = yToTime(y);
    
    setDragEnd({ y, time });
  };

  // Handle mouse up - create event
  const handleMouseUp = () => {
    if (!isDragging || !dragStart || !dragEnd) {
      setIsDragging(false);
      return;
    }
    
    // Calculate start and end times (ensure start < end)
    let startTime = dragStart.time;
    let endTime = dragEnd.time;
    
    if (endTime.totalMinutes < startTime.totalMinutes) {
      [startTime, endTime] = [endTime, startTime];
    }
    
    // Minimum 15 minute duration
    if (endTime.totalMinutes - startTime.totalMinutes < 15) {
      endTime = { ...startTime, totalMinutes: startTime.totalMinutes + 60 };
      endTime.hours = Math.floor(endTime.totalMinutes / 60);
      endTime.mins = endTime.totalMinutes % 60;
    }
    
    // Format times as HH:MM
    const startStr = `${startTime.hours.toString().padStart(2, '0')}:${startTime.mins.toString().padStart(2, '0')}`;
    const endStr = `${endTime.hours.toString().padStart(2, '0')}:${endTime.mins.toString().padStart(2, '0')}`;
    
    // Trigger create event callback
    if (onCreateEvent) {
      onCreateEvent(date, startStr, endStr);
    }
    
    setIsDragging(false);
    setDragStart(null);
    setDragEnd(null);
  };

  // Handle mouse leave - cancel drag
  const handleMouseLeave = () => {
    if (isDragging) {
      setIsDragging(false);
      setDragStart(null);
      setDragEnd(null);
    }
  };

  // Item drag handlers - Google Calendar style
  const handleItemDragStart = (item, e) => {
    // Calculate duration - parse as local time to avoid timezone issues
    const itemStart = parseLocalTime(item.start);
    const startMinutes = itemStart.getHours() * 60 + itemStart.getMinutes();
    const itemEnd = parseLocalTime(item.end);
    const endMinutes = itemEnd.getHours() * 60 + itemEnd.getMinutes();
    const duration = endMinutes - startMinutes;
    
    // Calculate offset from mouse click to top of item
    const itemTop = ((startMinutes - startHour * 60) / 60) * hourHeight;
    const rect = gridRef.current.getBoundingClientRect();
    const mouseY = e.clientY - rect.top;
    const offset = mouseY - itemTop;
    setDragOffset(offset);
    
    const dragData = { ...item, duration, startMinutes };
    setDraggedItem(dragData);
    
    // Store in dataTransfer for cross-column drops
    e.dataTransfer.setData('application/json', JSON.stringify({ ...dragData, offset }));
    
    // Set drag image to transparent (we'll render our own preview)
    const img = new Image();
    img.src = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7';
    e.dataTransfer.setDragImage(img, 0, 0);
    e.dataTransfer.effectAllowed = 'move';
  };

  const handleDragOver = (e) => {
    e.preventDefault();
    e.dataTransfer.dropEffect = 'move';
    
    // Try to get item and offset from local state or parse from transfer
    let item = draggedItem;
    let offset = dragOffset;
    if (!item) {
      // During dragover, we can't always access dataTransfer data in some browsers
      // But we can still show a preview based on mouse position
      // The actual item will be retrieved on drop
    }
    
    // Calculate preview position based on mouse Y, adjusted for click offset
    const rect = gridRef.current.getBoundingClientRect();
    const mouseY = e.clientY - rect.top;
    const adjustedY = Math.max(0, mouseY - offset); // Subtract offset to get item top
    const time = yToTime(adjustedY);
    const duration = item?.duration || 60;
    
    // Calculate preview top position (snapped to grid)
    const previewTop = ((time.totalMinutes - startHour * 60) / 60) * hourHeight;
    const previewHeight = (duration / 60) * hourHeight;
    
    setDragPreview({
      top: previewTop,
      height: Math.max(previewHeight, 24),
      startTime: time,
      duration,
      startLabel: formatTime(time.hours, time.mins),
      endLabel: formatTime(
        Math.floor((time.totalMinutes + duration) / 60),
        (time.totalMinutes + duration) % 60
      ),
      title: item?.title || '',
    });
  };

  const handleDragLeave = (e) => {
    // Only clear preview if actually leaving the grid
    if (!gridRef.current.contains(e.relatedTarget)) {
      setDragPreview(null);
    }
  };

  const handleDragEnd = () => {
    setDraggedItem(null);
    setDragPreview(null);
    setDragOffset(0);
  };

  const handleDrop = (e) => {
    e.preventDefault();
    
    // Get item from local state or dataTransfer
    let item = draggedItem;
    if (!item) {
      try {
        // Try application/json first (from existing calendar items)
        let data = e.dataTransfer.getData('application/json');
        if (data) {
          item = JSON.parse(data);
        } else {
          // Try 'task' key (from TaskSidebar)
          data = e.dataTransfer.getData('task');
          if (data) {
            const task = JSON.parse(data);
            // Transform sidebar task to calendar item format
            item = {
              ...task,
              isTask: true,
              type: 'task',
              taskId: task.id,
              duration: task.estimatedMinutes || 60,
            };
            console.log('[TimeGrid] Dropped task from sidebar:', item.title);
          }
        }
      } catch (err) {
        console.error('Failed to parse drop data:', err);
      }
    }
    
    if (!item) {
      console.log('[TimeGrid] No item found in drop');
      setDraggedItem(null);
      setDragPreview(null);
      return;
    }
    
    // For sidebar drops, we may not have dragPreview - calculate from mouse position
    if (!dragPreview) {
      const rect = gridRef.current.getBoundingClientRect();
      const mouseY = e.clientY - rect.top;
      const time = yToTime(mouseY);
      
      // Create a preview-like object with the calculated time
      const duration = item.duration || item.estimatedMinutes || 60;
      const startHours = time.hours;
      const startMins = Math.floor(time.mins / 15) * 15; // Snap to 15-minute intervals
      
      // Build new start datetime
      const newStart = new Date(date);
      newStart.setHours(startHours, startMins, 0, 0);
      const newEnd = new Date(newStart.getTime() + duration * 60 * 1000);
      
      console.log('[TimeGrid] Drop from sidebar - calculated times:', {
        date: date.toDateString(),
        start: newStart.toISOString(),
        end: newEnd.toISOString(),
      });
      
      onItemDrop?.(item, newStart, newEnd);
      setDraggedItem(null);
      setDragPreview(null);
      setDragOffset(0);
      return;
    }
    
    // Build new start datetime using the preview time
    const newStart = new Date(date);
    newStart.setHours(dragPreview.startTime.hours, dragPreview.startTime.mins, 0, 0);
    
    // Calculate new end based on original duration
    const duration = item.duration || 60;
    const newEnd = new Date(newStart.getTime() + duration * 60 * 1000);
    
    console.log('[TimeGrid] Drop - new times:', {
      date: date.toDateString(),
      start: newStart.toISOString(),
      end: newEnd.toISOString(),
      hours: dragPreview.startTime.hours,
      mins: dragPreview.startTime.mins,
    });
    
    // Call the drop handler
    onItemDrop?.(item, newStart, newEnd);
    
    setDraggedItem(null);
    setDragPreview(null);
    setDragOffset(0);
  };

  // Calculate drag selection rectangle
  const dragSelection = useMemo(() => {
    if (!isDragging || !dragStart || !dragEnd) return null;
    
    const top = Math.min(dragStart.y, dragEnd.y);
    const height = Math.abs(dragEnd.y - dragStart.y);
    
    // Get time range for display
    let startTime = dragStart.time;
    let endTime = dragEnd.time;
    if (endTime.totalMinutes < startTime.totalMinutes) {
      [startTime, endTime] = [endTime, startTime];
    }
    
    return {
      top,
      height: Math.max(height, 15), // Minimum height
      startLabel: formatTime(startTime.hours, startTime.mins),
      endLabel: formatTime(endTime.hours, endTime.mins),
    };
  }, [isDragging, dragStart, dragEnd]);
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
    const sorted = [...items].sort((a, b) => parseLocalTime(a.start) - parseLocalTime(b.start));
    
    // Group overlapping items
    const columns = [];
    sorted.forEach(item => {
      const itemStart = parseLocalTime(item.start).getTime();
      const itemEnd = parseLocalTime(item.end).getTime();
      
      // Find a column where this item doesn't overlap
      let placed = false;
      for (let col = 0; col < columns.length; col++) {
        const lastInCol = columns[col][columns[col].length - 1];
        const lastEnd = parseLocalTime(lastInCol.end).getTime();
        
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
    <div 
      ref={gridRef}
      className={`time-grid ${isDragging ? 'is-dragging' : ''} ${draggedItem || dragPreview ? 'is-dragging-item' : ''}`}
      style={{ height: `${gridHeight}px` }}
      onMouseDown={handleMouseDown}
      onMouseMove={handleMouseMove}
      onMouseUp={handleMouseUp}
      onMouseLeave={handleMouseLeave}
      onDragOver={handleDragOver}
      onDragLeave={handleDragLeave}
      onDragEnd={handleDragEnd}
      onDrop={handleDrop}
    >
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
            onDragStart={handleItemDragStart}
            style={{
              ...item.style,
              // Fade the original item while dragging
              opacity: draggedItem?.id === item.id ? 0.3 : 1,
            }}
          />
        ))}
      </div>

      {/* Drag preview - Google Calendar style ghost */}
      {dragPreview && (
        <div 
          className="drag-preview-item"
          style={{ 
            top: `${dragPreview.top}px`,
            height: `${dragPreview.height}px`,
            '--bucket-color': draggedItem ? (getBucket(draggedItem)?.color || '#6366f1') : '#6366f1',
          }}
        >
          <div className="drag-preview-content">
            <div className="drag-preview-title">{dragPreview.title || 'Moving...'}</div>
            <div className="drag-preview-time">
              {dragPreview.startLabel} - {dragPreview.endLabel}
            </div>
          </div>
        </div>
      )}

      {/* Drag selection overlay */}
      {dragSelection && (
        <div 
          className="drag-selection"
          style={{ 
            top: `${dragSelection.top}px`, 
            height: `${dragSelection.height}px` 
          }}
        >
          <div className="drag-selection-time">
            {dragSelection.startLabel} — {dragSelection.endLabel}
          </div>
        </div>
      )}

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
