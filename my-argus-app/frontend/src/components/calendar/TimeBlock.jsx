import React from 'react';

// Parse a datetime string as LOCAL time (not UTC)
const parseLocalTime = (dateStr) => {
  if (!dateStr) return new Date();
  const cleaned = String(dateStr).replace(/Z$/, '').replace(/[+-]\d{2}:\d{2}$/, '');
  const normalized = cleaned.replace(' ', 'T');
  const match = normalized.match(/(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):?(\d{2})?/);
  if (match) {
    const [, year, month, day, hour, min, sec = '0'] = match;
    return new Date(+year, +month - 1, +day, +hour, +min, +sec);
  }
  return new Date(dateStr);
};

/**
 * TimeBlock
 * 
 * A positioned block in the time grid representing an event or task block.
 * Height and position are calculated based on start/end times.
 * Supports drag-and-drop for rescheduling.
 */
const TimeBlock = ({ 
  item, 
  bucket, 
  startHour = 6, 
  hourHeight = 60,
  onClick,
  onDragStart,
  style = {}
}) => {
  const startTime = parseLocalTime(item.start);
  const endTime = parseLocalTime(item.end);
  
  // Calculate duration in minutes using full timestamps (handles multi-day spans)
  const durationMs = endTime.getTime() - startTime.getTime();
  let durationMinutes = Math.round(durationMs / (1000 * 60));
  
  // Sanity checks for duration
  if (durationMinutes <= 0) {
    console.warn('[TimeBlock] Invalid duration for item:', item.title, { start: item.start, end: item.end, durationMinutes });
    durationMinutes = 60; // Default to 1 hour
  }
  if (durationMinutes > 24 * 60) {
    console.warn('[TimeBlock] Duration exceeds 24 hours, capping:', item.title, durationMinutes);
    durationMinutes = 24 * 60; // Cap at 24 hours for display
  }
  
  // Calculate position based on start time within the day
  const startMinutes = startTime.getHours() * 60 + startTime.getMinutes();
  const top = ((startMinutes - startHour * 60) / 60) * hourHeight;
  
  // Calculate height, but cap it so it doesn't extend past the grid
  const maxVisibleMinutes = (24 - startTime.getHours()) * 60 - startTime.getMinutes();
  const displayDuration = Math.min(durationMinutes, maxVisibleMinutes);
  const height = Math.max((displayDuration / 60) * hourHeight, 24); // Min height 24px
  
  const formatTime = (date) => {
    return date.toLocaleTimeString('en-US', { 
      hour: 'numeric', 
      minute: '2-digit',
      hour12: true 
    }).toLowerCase();
  };

  const isEvent = item.type === 'event';
  const isCompact = height < 50;
  const isCompleted = item.status === 'completed' || item.status === 'done';

  // Drag handlers
  const handleDragStart = (e) => {
    e.dataTransfer.effectAllowed = 'move';
    onDragStart?.(item, e);
  };

  return (
    <div 
      className={`time-block ${isEvent ? 'time-block-event' : 'time-block-task'} ${isCompact ? 'compact' : ''} ${isCompleted ? 'completed' : ''}`}
      style={{
        '--bucket-color': bucket?.color || '#666',
        top: `${top}px`,
        height: `${height}px`,
        ...style,
      }}
      draggable
      onDragStart={handleDragStart}
      onClick={() => onClick?.(item)}
    >
      <div className="time-block-content">
        <div className="time-block-title">{item.title}</div>
        {!isCompact && (
          <div className="time-block-time">
            {formatTime(startTime)} - {formatTime(endTime)}
          </div>
        )}
        {!isCompact && item.location && (
          <div className="time-block-location">
            <i className="bi bi-geo-alt"></i> {item.location}
          </div>
        )}
      </div>
      
      {/* Type indicator */}
      <div className="time-block-indicator">
        {isEvent ? (
          <i className="bi bi-calendar-event" title="Event"></i>
        ) : (
          <i className="bi bi-check2-square" title="Task Block"></i>
        )}
      </div>
    </div>
  );
};

export default TimeBlock;
