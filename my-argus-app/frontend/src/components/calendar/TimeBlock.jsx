import React from 'react';

/**
 * TimeBlock
 * 
 * A positioned block in the time grid representing an event or task block.
 * Height and position are calculated based on start/end times.
 */
const TimeBlock = ({ 
  item, 
  bucket, 
  startHour = 6, 
  hourHeight = 60,
  onClick,
  style = {}
}) => {
  const startTime = new Date(item.start);
  const endTime = new Date(item.end);
  
  // Calculate position and height
  const startMinutes = startTime.getHours() * 60 + startTime.getMinutes();
  const endMinutes = endTime.getHours() * 60 + endTime.getMinutes();
  const duration = endMinutes - startMinutes;
  
  const top = ((startMinutes - startHour * 60) / 60) * hourHeight;
  const height = Math.max((duration / 60) * hourHeight, 24); // Min height 24px
  
  const formatTime = (date) => {
    return date.toLocaleTimeString('en-US', { 
      hour: 'numeric', 
      minute: '2-digit',
      hour12: true 
    }).toLowerCase();
  };

  const isEvent = item.type === 'event';
  const isCompact = height < 50;

  return (
    <div 
      className={`time-block ${isEvent ? 'time-block-event' : 'time-block-task'} ${isCompact ? 'compact' : ''}`}
      style={{
        '--bucket-color': bucket?.color || '#666',
        top: `${top}px`,
        height: `${height}px`,
        ...style,
      }}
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
