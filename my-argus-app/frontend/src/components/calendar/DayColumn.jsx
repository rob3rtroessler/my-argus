import React from 'react';
import TimeGrid from './TimeGrid';

/**
 * DayColumn
 * 
 * A single day in the week view with header and time grid.
 */
const DayColumn = ({ 
  date, 
  items, 
  buckets, 
  isToday,
  startHour = 6,
  endHour = 22,
  hourHeight = 60,
  onItemClick,
  onCreateEvent,
  onItemDrop,
}) => {
  const dayName = date.toLocaleDateString('en-US', { weekday: 'short' });
  const dayNum = date.getDate();

  return (
    <div className={`day-column ${isToday ? 'day-column-today' : ''}`}>
      {/* Day header */}
      <div className="day-column-header">
        <div className="day-name">{dayName}</div>
        <div className={`day-num ${isToday ? 'today' : ''}`}>{dayNum}</div>
      </div>
      
      {/* Time grid */}
      <div className="day-column-body">
        <TimeGrid
          date={date}
          items={items}
          buckets={buckets}
          startHour={startHour}
          endHour={endHour}
          hourHeight={hourHeight}
          onItemClick={onItemClick}
          onCreateEvent={onCreateEvent}
          onItemDrop={onItemDrop}
          isToday={isToday}
        />
      </div>
    </div>
  );
};

export default DayColumn;
