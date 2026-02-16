import React, { useState, useMemo } from 'react';
import { priorityColors } from '@/data/mockData';

/**
 * TaskSidebar
 * 
 * Sidebar showing unscheduled tasks grouped by bucket.
 * Tasks can be dragged onto the calendar to schedule them.
 */
const TaskSidebar = ({ 
  tasks, 
  buckets, 
  selectedBuckets,
  onTaskClick,
  onTaskComplete,
}) => {
  const [expandedBuckets, setExpandedBuckets] = useState(
    buckets.reduce((acc, b) => ({ ...acc, [b.id]: true }), {})
  );

  // Group tasks by bucket, filtered by selected buckets
  const tasksByBucket = useMemo(() => {
    const grouped = {};
    
    buckets.forEach(bucket => {
      if (selectedBuckets.includes(bucket.id)) {
        const bucketTasks = tasks.filter(t => t.bucketId === bucket.id && !t.completed);
        if (bucketTasks.length > 0) {
          grouped[bucket.id] = bucketTasks;
        }
      }
    });
    
    return grouped;
  }, [tasks, buckets, selectedBuckets]);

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
    if (minutes < 60) return `${minutes}m`;
    const hours = Math.floor(minutes / 60);
    const mins = minutes % 60;
    return mins > 0 ? `${hours}h ${mins}m` : `${hours}h`;
  };

  const totalTasks = Object.values(tasksByBucket).flat().length;

  return (
    <div className="task-sidebar">
      <div className="task-sidebar-header">
        <h5 className="mb-0">
          <i className="bi bi-list-task me-2"></i>
          Tasks
        </h5>
        <span className="badge bg-secondary">{totalTasks}</span>
      </div>

      <div className="task-sidebar-content">
        {Object.keys(tasksByBucket).length === 0 ? (
          <div className="text-center py-4 text-muted">
            <i className="bi bi-check-circle" style={{ fontSize: '2rem' }}></i>
            <p className="mt-2 mb-0 small">All caught up!</p>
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
                    <i className={bucket?.icon || 'bi-collection'}></i>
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
                        if (priorityOrder[a.priority] !== priorityOrder[b.priority]) {
                          return priorityOrder[a.priority] - priorityOrder[b.priority];
                        }
                        return new Date(a.dueDate) - new Date(b.dueDate);
                      })
                      .map(task => (
                        <div 
                          key={task.id} 
                          className="task-item"
                          onClick={() => onTaskClick?.(task)}
                          draggable
                          onDragStart={(e) => {
                            e.dataTransfer.setData('task', JSON.stringify(task));
                          }}
                        >
                          {/* Checkbox */}
                          <button 
                            className="task-checkbox"
                            onClick={(e) => {
                              e.stopPropagation();
                              onTaskComplete?.(task.id);
                            }}
                          >
                            <i className="bi bi-circle"></i>
                          </button>

                          {/* Task content */}
                          <div className="task-item-content">
                            <div className="task-item-title">{task.title}</div>
                            <div className="task-item-meta">
                              {/* Priority indicator */}
                              <span 
                                className="priority-dot"
                                style={{ backgroundColor: priorityColors[task.priority] }}
                                title={`${task.priority} priority`}
                              ></span>
                              
                              {/* Duration */}
                              <span className="task-duration">
                                <i className="bi bi-clock"></i>
                                {formatDuration(task.estimatedMinutes)}
                              </span>
                              
                              {/* Due date */}
                              <span className="task-due">
                                {formatDueDate(task.dueDate)}
                              </span>
                            </div>
                          </div>

                          {/* Drag handle */}
                          <div className="task-drag-handle">
                            <i className="bi bi-grip-vertical"></i>
                          </div>
                        </div>
                      ))}
                  </div>
                )}
              </div>
            );
          })
        )}
      </div>

      {/* Add task button */}
      <div className="task-sidebar-footer">
        <button className="btn btn-outline-primary btn-sm w-100">
          <i className="bi bi-plus-lg me-1"></i>
          Add Task
        </button>
      </div>
    </div>
  );
};

export default TaskSidebar;
