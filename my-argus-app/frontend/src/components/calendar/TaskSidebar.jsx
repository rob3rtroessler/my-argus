import React, { useState, useMemo } from 'react';
import { priorityColors } from '@/data/mockData';

/**
 * TaskSidebar
 * 
 * Sidebar showing unscheduled tasks and scheduled future tasks.
 * Tasks can be dragged onto the calendar to schedule them.
 */
const TaskSidebar = ({ 
  tasks, // Unscheduled tasks
  scheduledTasks = [], // Scheduled future tasks
  buckets, 
  selectedBuckets,
  onTaskClick,
  onTaskComplete,
}) => {
  const [expandedSections, setExpandedSections] = useState({
    unscheduled: true,
    scheduled: true,
  });
  const [expandedBuckets, setExpandedBuckets] = useState(
    buckets.reduce((acc, b) => ({ ...acc, [b.id]: true }), {})
  );

  // Group unscheduled tasks by bucket, filtered by selected buckets
  const tasksByBucket = useMemo(() => {
    const grouped = {};
    
    buckets.forEach(bucket => {
      if (selectedBuckets.includes(bucket.id)) {
        const bucketTasks = tasks.filter(t => t.bucketId === bucket.id && t.status !== 'completed' && t.status !== 'done');
        if (bucketTasks.length > 0) {
          grouped[bucket.id] = bucketTasks;
        }
      }
    });
    
    return grouped;
  }, [tasks, buckets, selectedBuckets]);

  const toggleSection = (section) => {
    setExpandedSections(prev => ({
      ...prev,
      [section]: !prev[section]
    }));
  };

  const toggleBucket = (bucketId) => {
    setExpandedBuckets(prev => ({
      ...prev,
      [bucketId]: !prev[bucketId]
    }));
  };

  const getBucket = (id) => buckets.find(b => b.id === id);

  const formatDueDate = (dueDate) => {
    const due = new Date(dueDate);
    const today = new Date();
    const tomorrow = new Date(today);
    tomorrow.setDate(tomorrow.getDate() + 1);

    if (due.toDateString() === today.toDateString()) {
      return 'Today';
    } else if (due.toDateString() === tomorrow.toDateString()) {
      return 'Tomorrow';
    } else {
      return due.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
    }
  };

  const formatDuration = (minutes) => {
    if (!minutes) return '';
    if (minutes < 60) return `${minutes}m`;
    const hours = Math.floor(minutes / 60);
    const mins = minutes % 60;
    return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
  };

  const formatScheduledTime = (dateStr) => {
    const date = new Date(dateStr);
    const today = new Date();
    const tomorrow = new Date(today);
    tomorrow.setDate(tomorrow.getDate() + 1);
    
    const timeStr = date.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' });
    
    if (date.toDateString() === today.toDateString()) {
      return `Today ${timeStr}`;
    } else if (date.toDateString() === tomorrow.toDateString()) {
      return `Tomorrow ${timeStr}`;
    } else {
      return date.toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric' }) + ` ${timeStr}`;
    }
  };

  const totalTasks = Object.values(tasksByBucket).flat().length;
  const totalScheduled = scheduledTasks.length;

  // Render a single task item
  const renderTaskItem = (task, showScheduled = false) => {
    const bucket = getBucket(task.bucketId);
    
    return (
      <div 
        key={task.id} 
        className={`task-item ${task.status === 'completed' || task.status === 'done' ? 'completed' : ''}`}
        onClick={() => onTaskClick?.(task)}
        draggable
        onDragStart={(e) => {
          e.dataTransfer.setData('task', JSON.stringify(task));
        }}
        style={{ '--bucket-color': bucket?.color || '#6c757d' }}
      >
        {/* Checkbox */}
        <button 
          className={`task-checkbox ${task.status === 'completed' || task.status === 'done' ? 'completed' : ''}`}
          onClick={(e) => {
            e.stopPropagation();
            onTaskComplete?.(task.id);
          }}
        >
          <i className={`bi ${task.status === 'completed' || task.status === 'done' ? 'bi-check-circle-fill' : 'bi-circle'}`}></i>
        </button>

        {/* Task content */}
        <div className="task-item-content">
          <div className="task-item-title">{task.title}</div>
          <div className="task-item-meta">
            {/* Scope color indicator */}
            <span 
              className="scope-dot"
              style={{ backgroundColor: bucket?.color || '#6c757d' }}
              title={bucket?.name}
            ></span>
            
            {/* Duration */}
            {task.estimatedMinutes && (
              <span className="task-duration">
                <i className="bi bi-clock"></i>
                {formatDuration(task.estimatedMinutes)}
              </span>
            )}
            
            {/* Scheduled time or due date */}
            {showScheduled && task.scheduledStart ? (
              <span className="task-scheduled">
                <i className="bi bi-calendar-event"></i>
                {formatScheduledTime(task.scheduledStart)}
              </span>
            ) : task.dueDate && (
              <span className="task-due">
                {formatDueDate(task.dueDate)}
              </span>
            )}
          </div>
        </div>

        {/* Drag handle */}
        <div className="task-drag-handle">
          <i className="bi bi-grip-vertical"></i>
        </div>
      </div>
    );
  };

  return (
    <div className="task-sidebar">
      <div className="task-sidebar-header">
        <span className="task-sidebar-title">Schedule Tasks</span>
      </div>

      <div className="task-sidebar-content">
        {/* Unscheduled Tasks Section */}
        <div className="task-section">
          <div 
            className="task-section-header"
            onClick={() => toggleSection('unscheduled')}
          >
            <div className="d-flex align-items-center gap-2">
              <span>Unscheduled</span>
              <span className="task-count-subtle">{totalTasks}</span>
            </div>
            <i className={`bi bi-chevron-${expandedSections.unscheduled ? 'up' : 'down'}`}></i>
          </div>

          {expandedSections.unscheduled && (
            <div className="task-section-content">
              {totalTasks === 0 ? (
                <div className="text-center py-3 text-muted small">
                  <i className="bi bi-check-circle d-block mb-1" style={{ fontSize: '1.2rem' }}></i>
                  All tasks scheduled!
                </div>
              ) : (
                Object.entries(tasksByBucket).map(([bucketId, bucketTasks]) => {
                  const bucket = getBucket(bucketId);
                  const isExpanded = expandedBuckets[bucketId];

                  return (
                    <div key={bucketId} className="task-bucket-group">
                      {/* Bucket header */}
                      <div 
                        className="task-bucket-header"
                        onClick={() => toggleBucket(bucketId)}
                        style={{ '--bucket-color': bucket?.color }}
                      >
                        <div className="d-flex align-items-center gap-2">
                          <span 
                            className="bucket-color-dot"
                            style={{ backgroundColor: bucket?.color }}
                          ></span>
                          <span>{bucket?.name}</span>
                          <span className="badge bg-light text-dark">{bucketTasks.length}</span>
                        </div>
                        <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'}`}></i>
                      </div>

                      {/* Tasks list */}
                      {isExpanded && (
                        <div className="task-bucket-tasks">
                          {bucketTasks
                            .sort((a, b) => {
                              // Sort by priority then due date
                              const priorityOrder = { high: 0, medium: 1, low: 2 };
                              const aPriority = priorityOrder[a.priority] ?? 3;
                              const bPriority = priorityOrder[b.priority] ?? 3;
                              if (aPriority !== bPriority) {
                                return aPriority - bPriority;
                              }
                              if (!a.dueDate && !b.dueDate) return 0;
                              if (!a.dueDate) return 1;
                              if (!b.dueDate) return -1;
                              return new Date(a.dueDate) - new Date(b.dueDate);
                            })
                            .map(task => renderTaskItem(task, false))}
                        </div>
                      )}
                    </div>
                  );
                })
              )}
            </div>
          )}
        </div>

        {/* Scheduled Future Tasks Section */}
        <div className="task-section">
          <div 
            className="task-section-header"
            onClick={() => toggleSection('scheduled')}
          >
            <div className="d-flex align-items-center gap-2">
              <span>Upcoming</span>
              <span className="task-count-subtle">{totalScheduled}</span>
            </div>
            <i className={`bi bi-chevron-${expandedSections.scheduled ? 'up' : 'down'}`}></i>
          </div>

          {expandedSections.scheduled && (
            <div className="task-section-content">
              {totalScheduled === 0 ? (
                <div className="text-center py-3 text-muted small">
                  <i className="bi bi-calendar d-block mb-1" style={{ fontSize: '1.2rem' }}></i>
                  No upcoming tasks
                </div>
              ) : (
                <div className="task-bucket-tasks">
                  {scheduledTasks.map(task => renderTaskItem(task, true))}
                </div>
              )}
            </div>
          )}
        </div>
      </div>
    </div>
  );
};

export default TaskSidebar;
