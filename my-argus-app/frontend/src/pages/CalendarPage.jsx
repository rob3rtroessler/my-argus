import React, { useState, useMemo, useEffect } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Button, ButtonGroup } from 'react-bootstrap';

// Components
import DayColumn from '@/components/calendar/DayColumn';
import EventDetailModal from '@/components/calendar/EventDetailModal';
import TaskDetailModal from '@/components/TaskDetailModal';

// Services
import { eventService, taskBlockService } from '@/services/storage';
import { taskApiService } from '@/services/taskApiService';

/**
 * CalendarPage
 * 
 * Calendar displayed in a single tile, consistent with scope detail page style.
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
  
  // View state
  const [currentDate, setCurrentDate] = useState(new Date());
  
  // Time grid settings
  const [startHour] = useState(6);
  const [endHour] = useState(22);
  const [hourHeight] = useState(60);
  
  // Modal state
  const [selectedItem, setSelectedItem] = useState(null);
  const [showItemModal, setShowItemModal] = useState(false);
  const [showTaskModal, setShowTaskModal] = useState(false);
  const [selectedTaskId, setSelectedTaskId] = useState(null);

  // Load data from storage and API
  useEffect(() => {
    loadData();
  }, []);

  const loadData = async () => {
    // Load events and task blocks from local storage
    setEvents(eventService.getAll());
    setTaskBlocks(taskBlockService.getAll());
    
    // Load tasks from API and filter for scheduled ones
    try {
      const tasks = await taskApiService.getAll({ include_completed: false });
      console.log('[Calendar] All tasks:', tasks.length);
      console.log('[Calendar] Tasks with scheduledStart:', tasks.filter(t => t.scheduledStart).length);
      
      // Transform scheduled tasks to calendar items
      // If only scheduledStart is set, default to 1 hour duration (or use estimatedMinutes)
      const scheduled = tasks
        .filter(task => task.scheduledStart)
        .map(task => {
          // Keep the original datetime string to preserve timezone
          let endTime = task.scheduledEnd;
          
          if (!endTime) {
            // Calculate end time based on duration
            const start = new Date(task.scheduledStart);
            const duration = task.estimatedMinutes || 60;
            endTime = new Date(start.getTime() + duration * 60 * 1000).toISOString();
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
      
      console.log('[Calendar] Scheduled tasks for calendar:', scheduled);
      setScheduledTasks(scheduled);
    } catch (err) {
      console.error('Failed to load scheduled tasks:', err);
    }
  };

  // Navigation
  const navigateWeek = (direction) => {
    const newDate = new Date(currentDate);
    newDate.setDate(newDate.getDate() + (direction * 7));
    setCurrentDate(newDate);
  };

  const goToToday = () => {
    setCurrentDate(new Date());
  };

  // Get week dates
  const weekDates = useMemo(() => {
    const dates = [];
    const startOfWeek = new Date(currentDate);
    const day = startOfWeek.getDay();
    startOfWeek.setDate(startOfWeek.getDate() - day); // Start from Sunday
    
    for (let i = 0; i < 7; i++) {
      const date = new Date(startOfWeek);
      date.setDate(date.getDate() + i);
      dates.push(date);
    }
    return dates;
  }, [currentDate]);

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
      const itemDate = new Date(item.start).toDateString();
      return itemDate === dateStr;
    });
  };

  // Item handlers
  const handleItemClick = (item) => {
    if (item.isTask) {
      // Open task modal for scheduled tasks
      setSelectedTaskId(item.taskId);
      setShowTaskModal(true);
    } else {
      // Open event modal for events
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
            <ButtonGroup size="sm">
              <Button variant="outline-secondary" onClick={() => navigateWeek(-1)}>
                <i className="bi bi-chevron-left"></i>
              </Button>
              <Button variant="outline-secondary" onClick={goToToday}>
                Today
              </Button>
              <Button variant="outline-secondary" onClick={() => navigateWeek(1)}>
                <i className="bi bi-chevron-right"></i>
              </Button>
            </ButtonGroup>
          </div>
        </div>

        {/* Calendar Content */}
        <div className="tile-body calendar-tile-body">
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

            {/* Day columns */}
            <div className="week-grid">
              {weekDates.map(date => (
                <DayColumn
                  key={date.toISOString()}
                  date={date}
                  items={getItemsForDate(date)}
                  buckets={bucketsForChildren}
                  isToday={isToday(date)}
                  startHour={startHour}
                  endHour={endHour}
                  hourHeight={hourHeight}
                  onItemClick={handleItemClick}
                />
              ))}
            </div>
          </div>
        </div>
      </div>

      {/* Event Detail Modal */}
      <EventDetailModal
        event={selectedItem}
        bucket={selectedItem ? getScopeById(selectedItem.scopeId) : null}
        show={showItemModal}
        onHide={handleCloseModal}
        onEdit={(item) => console.log('Edit item:', item)}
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
    </div>
  );
};

export default CalendarPage;
