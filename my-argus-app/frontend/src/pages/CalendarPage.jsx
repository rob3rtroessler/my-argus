import React, { useState, useMemo, useEffect, useRef, useCallback } from 'react';
import { useOutletContext } from 'react-router-dom';

// Components
import DayColumn from '@/components/calendar/DayColumn';
import EventDetailModal from '@/components/calendar/EventDetailModal';
import TaskDetailModal from '@/components/TaskDetailModal';
import TaskSidebar from '@/components/calendar/TaskSidebar';
import TimelineBrush from '@/components/calendar/TimelineBrush';

// Services
import { taskBlockService } from '@/services/storage';
import { taskApiService } from '@/services/taskApiService';
import { eventApiService } from '@/services/eventApiService';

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

// Format date as local ISO string (without UTC conversion)
const toLocalISOString = (date) => {
  const pad = (n) => String(n).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
};

/**
 * CalendarPage
 * 
 * Calendar displayed in a single tile, consistent with scope detail page style.
 * Supports click-drag to create new events.
 */
const CalendarPage = () => {
  const { 
    scopes,
    spheres,
    activeScopeFilter, 
    getScopeColor,
  } = useOutletContext() || {};
  
  // Data from storage and API
  const [events, setEvents] = useState([]);
  const [taskBlocks, setTaskBlocks] = useState([]);
  const [scheduledTasks, setScheduledTasks] = useState([]);
  const [allTasks, setAllTasks] = useState([]); // All tasks for sidebar
  
  // Task sidebar state
  const [showTaskSidebar, setShowTaskSidebar] = useState(false);
  
  // View state - controlled by brush (14-day window: 6 days before, today, 7 days after)
  const [visibleDays, setVisibleDays] = useState(14);
  
  // Timeline date range (default: 3 months back, 3 months forward)
  const [timelineRange, setTimelineRange] = useState(() => {
    const now = new Date();
    const start = new Date(now);
    start.setMonth(start.getMonth() - 3);
    start.setDate(1);
    const end = new Date(now);
    end.setMonth(end.getMonth() + 3);
    end.setDate(0);
    end.setMonth(end.getMonth() + 1);
    return {
      start: start.toISOString().split('T')[0],
      end: end.toISOString().split('T')[0]
    };
  });
  
  // Time grid settings - full 24h calendar
  const [hourHeight] = useState(60);
  const startHour = 0;
  const endHour = 23;
  
  // Reference for scrolling to default time
  const calendarScrollRef = useRef(null);
  
  // Modal state
  const [selectedItem, setSelectedItem] = useState(null);
  const [showItemModal, setShowItemModal] = useState(false);
  const [showTaskModal, setShowTaskModal] = useState(false);
  const [selectedTaskId, setSelectedTaskId] = useState(null);
  
  // Create event modal state
  const [showCreateModal, setShowCreateModal] = useState(false);
  const [createEventDate, setCreateEventDate] = useState(null);
  const [createEventStartTime, setCreateEventStartTime] = useState(null);
  const [createEventEndTime, setCreateEventEndTime] = useState(null);
  
  // Calendar grid ref
  const weekGridRef = useRef(null);
  const [dayOffset, setDayOffset] = useState(-6); // Start 6 days before today (today in center of 14-day view)

  // Load data from storage and API
  useEffect(() => {
    loadData();
  }, []);
  
  // Auto-scroll to 7 AM on initial load
  useEffect(() => {
    if (calendarScrollRef.current) {
      const scrollTo7AM = 7 * hourHeight; // 7 hours * 60px per hour
      calendarScrollRef.current.scrollTop = scrollTo7AM;
    }
  }, [hourHeight]);

  const loadData = async () => {
    // Load task blocks from local storage
    setTaskBlocks(taskBlockService.getAll());
    
    // Load events from API
    try {
      const apiEvents = await eventApiService.getAll();
      console.log('[Calendar] Events from API:', apiEvents.length);
      setEvents(apiEvents);
    } catch (err) {
      console.error('Failed to load events:', err);
    }
    
    // Load tasks from API and filter for scheduled ones
    try {
      const tasks = await taskApiService.getAll({ include_completed: true });
      console.log('[Calendar] All tasks:', tasks.length);
      console.log('[Calendar] Tasks with scheduledStart:', tasks.filter(t => t.scheduledStart).length);
      
      // Store all tasks for sidebar
      setAllTasks(tasks);
      
      // Transform scheduled tasks to calendar items
      // If only scheduledStart is set, default to 1 hour duration (or use estimatedMinutes)
      const scheduled = tasks
        .filter(task => task.scheduledStart)
        .map(task => {
          // Keep the original datetime string to preserve timezone
          let endTime = task.scheduledEnd;
          
          if (!endTime) {
            // Calculate end time based on duration - parse as local time
            const start = parseLocalTime(task.scheduledStart);
            const duration = task.estimatedMinutes || 60;
            const endDate = new Date(start.getTime() + duration * 60 * 1000);
            endTime = toLocalISOString(endDate);
          }
          
          return {
            id: `task-${task.id}`,
            taskId: task.id,
            title: task.title,
            start: task.scheduledStart,  // Keep original string
            end: endTime,
            type: 'task',
            scopeId: task.scopeId,
            status: task.status,
            priority: task.priority,
            isTask: true,
          };
        });
      
      // Debug: Log tasks with potentially problematic times
      scheduled.forEach(task => {
        const start = new Date(task.start);
        const end = new Date(task.end);
        const durationHours = (end - start) / (1000 * 60 * 60);
        if (durationHours > 12 || durationHours < 0) {
          console.warn('[Calendar] Task with unusual duration:', {
            title: task.title,
            start: task.start,
            end: task.end,
            durationHours: durationHours.toFixed(2)
          });
        }
      });
      
      console.log('[Calendar] Scheduled tasks for calendar:', scheduled);
      setScheduledTasks(scheduled);
    } catch (err) {
      console.error('Failed to load scheduled tasks:', err);
    }
  };

  // Generate dates to display based on dayOffset and visibleDays
  const weekDates = useMemo(() => {
    const dates = [];
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const startDate = new Date(today);
    startDate.setDate(today.getDate() + dayOffset);
    
    for (let i = 0; i < visibleDays; i++) {
      const date = new Date(startDate);
      date.setDate(date.getDate() + i);
      dates.push(date);
    }
    return dates;
  }, [dayOffset, visibleDays]);
  
  // Handle brush selection change from timeline
  const handleBrushChange = useCallback((newOffset, numDays) => {
    setDayOffset(newOffset);
    setVisibleDays(numDays);
  }, []);

  // Get all calendar items (events + task blocks + scheduled tasks)
  const allItems = useMemo(() => {
    return [...events, ...taskBlocks, ...scheduledTasks];
  }, [events, taskBlocks, scheduledTasks]);

  // Filter items by active scope filter from sidebar
  const filteredItems = useMemo(() => {
    if (!activeScopeFilter) {
      return allItems;
    }
    return allItems.filter(item => item.scopeId === activeScopeFilter);
  }, [allItems, activeScopeFilter]);

  // Get items for a specific date
  const getItemsForDate = (date) => {
    const dateStr = date.toDateString();
    return filteredItems.filter(item => {
      const itemDate = parseLocalTime(item.start).toDateString();
      return itemDate === dateStr;
    });
  };

  // Item handlers
  const handleItemClick = (item) => {
    console.log('[Calendar] handleItemClick called with item:', item);
    console.log('[Calendar] item.eventId:', item?.eventId, 'item.id:', item?.id);
    if (item.isTask) {
      // Open task modal for scheduled tasks
      setSelectedTaskId(item.taskId);
      setShowTaskModal(true);
    } else {
      // Open event modal for events
      console.log('[Calendar] Setting selectedItem and opening modal');
      setSelectedItem(item);
      setShowItemModal(true);
    }
  };

  const handleCloseModal = () => {
    setShowItemModal(false);
    setSelectedItem(null);
  };

  const handleCloseTaskModal = () => {
    setShowTaskModal(false);
    setSelectedTaskId(null);
  };

  const handleTaskUpdate = () => {
    // Reload tasks after update
    loadData();
    handleCloseTaskModal();
  };

  // Create event handlers
  const handleOpenCreateModal = () => {
    setCreateEventDate(new Date());
    setCreateEventStartTime(null);
    setCreateEventEndTime(null);
    setShowCreateModal(true);
  };

  const handleCreateEventFromDrag = (date, startTime, endTime) => {
    setCreateEventDate(date);
    setCreateEventStartTime(startTime);
    setCreateEventEndTime(endTime);
    setShowCreateModal(true);
  };

  const handleCloseCreateModal = () => {
    setShowCreateModal(false);
    setCreateEventDate(null);
    setCreateEventStartTime(null);
    setCreateEventEndTime(null);
  };

  const handleCreateEvent = (created) => {
    loadData();
    handleCloseCreateModal();
  };

  // Handle drag-drop rescheduling
  const handleItemDrop = async (item, newStart, newEnd) => {
    const startStr = toLocalISOString(newStart);
    const endStr = toLocalISOString(newEnd);
    console.log('[Calendar] Item dropped:', item.title, 'New times:', startStr, '-', endStr);
    console.log('[Calendar] Item details:', { isTask: item.isTask, type: item.type, taskId: item.taskId, id: item.id });
    
    try {
      if (item.isTask || item.type === 'task') {
        // Update task scheduled times
        // taskId from sidebar is just `id`, from calendar it's prefixed with 'task-'
        const taskId = item.taskId || item.id?.replace?.('task-', '') || item.id;
        console.log('[Calendar] Scheduling task:', taskId);
        await taskApiService.update(taskId, {
          scheduledStart: startStr,
          scheduledEnd: endStr,
        });
        console.log('[Calendar] Task scheduled successfully:', taskId);
      } else {
        // Update event times
        const eventId = item.eventId || item.id;
        await eventApiService.update(eventId, {
          start_time: startStr,
          end_time: endStr,
        });
        console.log('[Calendar] Event rescheduled:', eventId);
      }
      
      // Reload data to reflect changes
      loadData();
    } catch (err) {
      console.error('[Calendar] Failed to reschedule item:', err);
    }
  };

  const handleEventUpdate = () => {
    loadData();
    handleCloseModal();
  };

  const handleEventDelete = () => {
    loadData();
    handleCloseModal();
  };

  // Check if a date is today
  const isToday = (date) => {
    return date.toDateString() === new Date().toDateString();
  };

  // Format week range for header
  const weekRangeStr = useMemo(() => {
    const start = weekDates[0];
    const end = weekDates[6];
    const startMonth = start.toLocaleDateString('en-US', { month: 'short' });
    const endMonth = end.toLocaleDateString('en-US', { month: 'short' });
    const year = end.getFullYear();
    
    if (startMonth === endMonth) {
      return `${startMonth} ${start.getDate()} - ${end.getDate()}, ${year}`;
    }
    return `${startMonth} ${start.getDate()} - ${endMonth} ${end.getDate()}, ${year}`;
  }, [weekDates]);

  // Get scope by ID for modal
  const getScopeById = (scopeId) => {
    return scopes?.find(s => s.id === scopeId) || null;
  };

  // Build buckets-compatible array for child components
  const bucketsForChildren = useMemo(() => {
    return (scopes || []).map(scope => ({
      ...scope,
      color: getScopeColor ? getScopeColor(scope) : scope.color,
      bucketId: scope.id,
    }));
  }, [scopes, getScopeColor]);

  // Split tasks for sidebar: unscheduled vs scheduled future
  const { unscheduledTasks, scheduledFutureTasks } = useMemo(() => {
    const now = new Date();
    const unscheduled = [];
    const scheduledFuture = [];
    
    allTasks.forEach(task => {
      // Map scopeId to bucketId for sidebar compatibility (frontend uses camelCase)
      const taskWithBucket = {
        ...task,
        bucketId: task.scopeId,
      };
      
      if (!task.scheduledStart) {
        // Unscheduled task
        unscheduled.push(taskWithBucket);
      } else {
        // Check if scheduled for future
        const scheduledDate = new Date(task.scheduledStart);
        if (scheduledDate > now && task.status !== 'done') {
          scheduledFuture.push(taskWithBucket);
        }
      }
    });
    
    // Sort unscheduled by due date
    unscheduled.sort((a, b) => {
      if (!a.dueDate && !b.dueDate) return 0;
      if (!a.dueDate) return 1;
      if (!b.dueDate) return -1;
      return new Date(a.dueDate) - new Date(b.dueDate);
    });
    
    // Sort scheduled by scheduled time
    scheduledFuture.sort((a, b) => new Date(a.scheduledStart) - new Date(b.scheduledStart));
    
    return { unscheduledTasks: unscheduled, scheduledFutureTasks: scheduledFuture };
  }, [allTasks]);

  // Count events for header
  const eventCount = filteredItems.length;

  return (
    <div className="calendar-page-container">
      <div className="tile calendar-tile" id="calendar-page-tile">
        {/* Tile Header */}
        <div className="tile-header">
          <div className="calendar-tile-title">
            <span className="tile-title">Calendar</span>
            <span className="tile-subtitle">{weekRangeStr}</span>
          </div>
          
          <div className="calendar-tile-actions">
            <button 
              className="action-badge primary"
              onClick={handleOpenCreateModal}
            >
              <i className="bi bi-plus"></i>
              Add Event
            </button>
            
            <button
              className={`action-badge ${showTaskSidebar ? 'has-selection' : ''}`}
              onClick={() => setShowTaskSidebar(!showTaskSidebar)}
            >
              <i className="bi bi-plus"></i>
              Schedule Tasks
            </button>
          </div>
        </div>

        {/* Calendar Content with optional Task Sidebar */}
        <div className={`tile-body calendar-tile-body ${showTaskSidebar ? 'with-sidebar' : ''}`}>
          <div className="calendar-content-wrapper" ref={calendarScrollRef}>
            <div className="calendar-week-wrapper">
            {/* Time labels column */}
            <div className="time-labels">
              <div className="time-labels-header"></div>
              <div className="time-labels-body">
                {Array.from({ length: endHour - startHour + 1 }, (_, i) => startHour + i).map(hour => (
                  <div 
                    key={hour} 
                    className="time-label"
                    style={{ height: `${hourHeight}px` }}
                  >
                    {hour === 0 ? '12 AM' : hour === 12 ? '12 PM' : hour < 12 ? `${hour} AM` : `${hour - 12} PM`}
                  </div>
                ))}
              </div>
            </div>

            {/* Day columns grid - controlled by brush */}
            <div 
              className="week-grid"
              ref={weekGridRef}
              style={{
                gridTemplateColumns: `repeat(${visibleDays}, 1fr)`,
              }}
            >
              {weekDates.map((date) => (
                <DayColumn
                  key={`day-${date.getFullYear()}-${date.getMonth()}-${date.getDate()}`}
                  date={date}
                  items={getItemsForDate(date)}
                  buckets={bucketsForChildren}
                  isToday={isToday(date)}
                  startHour={startHour}
                  endHour={endHour}
                  hourHeight={hourHeight}
                  onItemClick={handleItemClick}
                  onCreateEvent={handleCreateEventFromDrag}
                  onItemDrop={handleItemDrop}
                />
              ))}
            </div>
          </div>
          </div>
          
          {/* Task Sidebar */}
          {showTaskSidebar && (
            <TaskSidebar
              tasks={unscheduledTasks}
              scheduledTasks={scheduledFutureTasks}
              buckets={bucketsForChildren}
              selectedBuckets={bucketsForChildren.map(b => b.id)}
              onTaskClick={(task) => {
                setSelectedTaskId(task.id);
                setShowTaskModal(true);
              }}
              onTaskComplete={async (taskId) => {
                try {
                  await taskApiService.update(taskId, { status: 'done' });
                  loadData();
                } catch (err) {
                  console.error('Failed to complete task:', err);
                }
              }}
            />
          )}
        </div>
      </div>

      {/* Timeline Brush Tile */}
      <div className="tile timeline-brush-tile">
        <div className="tile-header">
          <span className="tile-title">Timeline</span>
          <div className="timeline-range-picker">
            <input
              type="date"
              value={timelineRange.start}
              onChange={(e) => setTimelineRange(prev => ({ ...prev, start: e.target.value }))}
              className="timeline-date-input"
            />
            <span className="timeline-range-separator">–</span>
            <input
              type="date"
              value={timelineRange.end}
              onChange={(e) => setTimelineRange(prev => ({ ...prev, end: e.target.value }))}
              className="timeline-date-input"
            />
          </div>
        </div>
        <div className="tile-body" style={{ padding: 0 }}>
          <TimelineBrush
            items={[...events, ...scheduledTasks]}
            scopes={scopes || []}
            spheres={spheres || []}
            getScopeColor={getScopeColor}
            visibleDays={visibleDays}
            dayOffset={dayOffset}
            onBrushChange={handleBrushChange}
            startDate={new Date(timelineRange.start)}
            endDate={new Date(timelineRange.end)}
            height={160}
          />
        </div>
      </div>

      {/* Event Detail/Edit Modal */}
      <EventDetailModal
        show={showItemModal}
        onHide={handleCloseModal}
        eventId={selectedItem?.eventId || selectedItem?.id}
        isCreateMode={false}
        scopes={scopes || []}
        spheres={spheres || []}
        getScopeColor={getScopeColor}
        onUpdate={handleEventUpdate}
        onDelete={handleEventDelete}
      />

      {/* Task Detail Modal */}
      <TaskDetailModal
        show={showTaskModal}
        onHide={handleCloseTaskModal}
        taskId={selectedTaskId}
        scopes={scopes || []}
        spheres={spheres || []}
        getScopeColor={getScopeColor}
        onUpdate={handleTaskUpdate}
        onDelete={handleTaskUpdate}
      />

      {/* Create Event Modal (uses same EventDetailModal in create mode) */}
      <EventDetailModal
        show={showCreateModal}
        onHide={handleCloseCreateModal}
        isCreateMode={true}
        scopes={scopes || []}
        spheres={spheres || []}
        getScopeColor={getScopeColor}
        onCreate={handleCreateEvent}
        initialDate={createEventDate}
        initialStartTime={createEventStartTime}
        initialEndTime={createEventEndTime}
      />
    </div>
  );
};

export default CalendarPage;
