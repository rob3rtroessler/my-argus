import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Form } from 'react-bootstrap';
import { taskApiService } from '@/services/taskApiService';
import TaskDetailModal from '@/components/TaskDetailModal';

/**
 * TasksPage
 * 
 * Central task management with tile-based layout.
 * Features search, sort, and show completed toggle in header.
 * 
 * Now uses Databricks backend API for tasks.
 * Spheres/Scopes come from DashboardLayout context (also from API).
 * Uses Motion-style TaskDetailModal for both create and view/edit.
 */
const TasksPage = () => {
  // Get spheres, scopes, and helpers from DashboardLayout context
  const { 
    spheres = [], 
    scopes = [], 
    activeScopeFilter, 
    getScopeColor 
  } = useOutletContext() || {};
  
  const [tasks, setTasks] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [searchQuery, setSearchQuery] = useState('');
  const [showCompleted, setShowCompleted] = useState(false);
  const [sortBy, setSortBy] = useState('dueDate');
  const [showSortDropdown, setShowSortDropdown] = useState(false);
  
  // Modal state - unified for create and edit
  const [modalMode, setModalMode] = useState(null); // null, 'create', or 'edit'
  const [selectedTaskId, setSelectedTaskId] = useState(null);

  useEffect(() => {
    loadData();
  }, []);

  const loadData = async () => {
    setLoading(true);
    setError(null);
    try {
      // Load tasks from API
      // Spheres and Scopes come from DashboardLayout context
      const tasksData = await taskApiService.getAll({ include_completed: true });
      setTasks(tasksData);
    } catch (err) {
      console.error('Failed to load tasks:', err);
      setError('Failed to load tasks. Is the backend running?');
    } finally {
      setLoading(false);
    }
  };

  const handleToggleTask = async (taskId) => {
    const task = tasks.find(t => t.id === taskId);
    if (task) {
      try {
        await taskApiService.toggleComplete(taskId, task.completed);
        loadData();
      } catch (err) {
        console.error('Failed to toggle task:', err);
      }
    }
  };

  // Open modal for creating a new task
  const handleOpenCreateModal = () => {
    setSelectedTaskId(null);
    setModalMode('create');
  };

  // Open modal for viewing/editing existing task
  const handleOpenEditModal = (taskId) => {
    setSelectedTaskId(taskId);
    setModalMode('edit');
  };

  // Close modal
  const handleCloseModal = () => {
    setSelectedTaskId(null);
    setModalMode(null);
  };

  // Called when task is created
  const handleTaskCreated = () => {
    loadData();
  };

  // Called when task is updated
  const handleTaskUpdated = () => {
    loadData();
  };

  // Called when task is deleted  
  const handleTaskDeleted = () => {
    loadData();
  };

  const getScope = (scopeId) => scopes.find(s => s.id === scopeId);

  // Filter and sort tasks
  const processedTasks = useMemo(() => {
    let filtered = [...tasks];

    // Filter by search
    if (searchQuery) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter(t =>
        t.title.toLowerCase().includes(query) ||
        (t.description && t.description.toLowerCase().includes(query))
      );
    }

    // Filter by scope
    if (activeScopeFilter) {
      filtered = filtered.filter(t => t.scopeId === activeScopeFilter);
    }

    // Filter completed
    if (!showCompleted) {
      filtered = filtered.filter(t => !t.completed);
    }

    // Sort
    filtered.sort((a, b) => {
      if (sortBy === 'dueDate') {
        if (!a.dueDate) return 1;
        if (!b.dueDate) return -1;
        return new Date(a.dueDate) - new Date(b.dueDate);
      }
      if (sortBy === 'priority') {
        const order = { high: 0, medium: 1, low: 2 };
        return (order[a.priority] || 2) - (order[b.priority] || 2);
      }
      if (sortBy === 'scope') {
        const scopeA = getScope(a.scopeId)?.name || '';
        const scopeB = getScope(b.scopeId)?.name || '';
        return scopeA.localeCompare(scopeB);
      }
      return 0;
    });

    return filtered;
  }, [tasks, searchQuery, activeScopeFilter, showCompleted, sortBy]);

  // Group by date
  const today = new Date();
  today.setHours(0, 0, 0, 0);
  
  const groupedTasks = useMemo(() => {
    const groups = {
      overdue: [],
      today: [],
      upcoming: [],
      later: [],
      noDue: [],
    };

    processedTasks.forEach(task => {
      if (task.completed && showCompleted) {
        groups.later.push(task);
        return;
      }
      
      if (!task.dueDate) {
        groups.noDue.push(task);
        return;
      }
      
      const due = new Date(task.dueDate);
      due.setHours(0, 0, 0, 0);
      const diffDays = Math.floor((due - today) / (1000 * 60 * 60 * 24));
      
      if (diffDays < 0) {
        groups.overdue.push(task);
      } else if (diffDays === 0) {
        groups.today.push(task);
      } else if (diffDays <= 7) {
        groups.upcoming.push(task);
      } else {
        groups.later.push(task);
      }
    });

    return groups;
  }, [processedTasks, showCompleted]);

  const formatDueDate = (dateStr) => {
    if (!dateStr) return '';
    const date = new Date(dateStr);
    const diffDays = Math.floor((date - today) / (1000 * 60 * 60 * 24));
    
    if (diffDays < 0) return `${Math.abs(diffDays)}d overdue`;
    if (diffDays === 0) return 'Today';
    if (diffDays === 1) return 'Tomorrow';
    if (diffDays <= 7) return date.toLocaleDateString('en-US', { weekday: 'short' });
    return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  };

  const sortOptions = [
    { value: 'dueDate', label: 'Due Date' },
    { value: 'priority', label: 'Priority' },
    { value: 'scope', label: 'Scope' },
  ];

  const TaskItem = ({ task }) => {
    const scope = getScope(task.scopeId);
    const scopeColor = scope ? (getScopeColor ? getScopeColor(scope) : scope.color) : null;
    
    return (
      <div 
        className={`task-row ${task.completed ? 'completed' : ''} priority-${task.priority} ${scopeColor ? 'has-scope' : ''}`}
        style={scopeColor ? { '--task-scope-color': scopeColor } : undefined}
        onClick={() => handleOpenEditModal(task.id)}
      >
        <Form.Check
          type="checkbox"
          checked={task.completed || false}
          onChange={(e) => {
            e.stopPropagation();
            handleToggleTask(task.id);
          }}
          onClick={(e) => e.stopPropagation()}
          className="task-checkbox"
        />
        <div className="task-content">
          <div className="task-title">{task.title}</div>
          {task.description && (
            <div className="task-description">{task.description}</div>
          )}
        </div>
        <div className="task-meta">
          {scope && (
            <span 
              className="task-scope-badge"
              style={{ 
                background: `color-mix(in srgb, ${scopeColor} 15%, transparent)`,
                color: scopeColor 
              }}
            >
              {scope.name}
            </span>
          )}
          {task.energyLevel && (
            <span 
              className={`task-energy task-energy-${task.energyLevel}`}
              title={task.energyLevel === 'high_focus' ? 'High Focus' : task.energyLevel === 'low_energy' ? 'Low Energy' : 'Medium'}
            >
              <i className={
                task.energyLevel === 'high_focus' ? 'bi bi-lightning-charge-fill' :
                task.energyLevel === 'low_energy' ? 'bi bi-battery-half' :
                'bi bi-lightning-charge'
              }></i>
            </span>
          )}
          {task.scheduledStart && (
            <span className="task-scheduled" title="Scheduled">
              <i className="bi bi-calendar-event"></i>
              {new Date(task.scheduledStart).toLocaleDateString('en-US', { 
                month: 'short', 
                day: 'numeric',
                hour: 'numeric',
                minute: '2-digit'
              })}
            </span>
          )}
          {task.dueDate && (
            <span className={`task-due ${new Date(task.dueDate) < today ? 'overdue' : ''}`}>
              {formatDueDate(task.dueDate)}
            </span>
          )}
          {task.estimatedMinutes && (
            <span className="task-estimate">{task.estimatedMinutes}m</span>
          )}
        </div>
        <div className={`task-priority-dot ${task.priority}`} title={task.priority} />
      </div>
    );
  };

  const TaskGroup = ({ title, tasks, className }) => {
    if (tasks.length === 0) return null;
    
    return (
      <div className={`task-group ${className || ''}`}>
        <div className="task-group-header">
          <span className="task-group-title">{title}</span>
          <span className="task-group-count">{tasks.length}</span>
        </div>
        <div className="task-group-list">
          {tasks.map(task => (
            <TaskItem key={task.id} task={task} />
          ))}
        </div>
      </div>
    );
  };

  return (
    <div className="tasks-page-container">
      <div className="tile tasks-tile">
        {/* Tile Header */}
        <div className="tile-header tasks-tile-header">
          <div className="tasks-tile-title">
            <span className="tile-title">Tasks</span>
            <span className="tasks-tile-count">{processedTasks.length}</span>
          </div>

          <div className="tasks-tile-actions">
            {/* Search */}
            <div className="tasks-search-input">
              <i className="bi bi-search"></i>
              <input
                type="text"
                placeholder="Search..."
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
              />
              {searchQuery && (
                <button className="search-clear" onClick={() => setSearchQuery('')}>
                  <i className="bi bi-x"></i>
                </button>
              )}
            </div>

            {/* Sort Dropdown */}
            <div className="tasks-sort-dropdown-wrapper">
              <button 
                className="action-badge"
                onClick={() => setShowSortDropdown(!showSortDropdown)}
              >
                <i className="bi bi-sort-down"></i>
                {sortOptions.find(o => o.value === sortBy)?.label}
                <i className="bi bi-chevron-down"></i>
              </button>
              
              {showSortDropdown && (
                <>
                  <div 
                    className="tasks-sort-backdrop" 
                    onClick={() => setShowSortDropdown(false)} 
                  />
                  <div className="tasks-sort-dropdown">
                    {sortOptions.map(opt => (
                      <button
                        key={opt.value}
                        className={`sort-dropdown-item ${sortBy === opt.value ? 'active' : ''}`}
                        onClick={() => {
                          setSortBy(opt.value);
                          setShowSortDropdown(false);
                        }}
                      >
                        {opt.label}
                        {sortBy === opt.value && <i className="bi bi-check"></i>}
                      </button>
                    ))}
                  </div>
                </>
              )}
            </div>

            {/* Show Completed Toggle */}
            <button 
              className={`action-badge ${showCompleted ? 'has-selection' : ''}`}
              onClick={() => setShowCompleted(!showCompleted)}
            >
              <i className={`bi ${showCompleted ? 'bi-check-square' : 'bi-square'}`}></i>
              Completed
            </button>

            <button 
              className="action-badge primary"
              onClick={handleOpenCreateModal}
            >
              <i className="bi bi-plus"></i>
              New Task
            </button>
          </div>
        </div>

        {/* Tile Body */}
        <div className="tile-body tasks-tile-body">
          {loading ? (
            <div className="tasks-empty">
              <p>Loading tasks...</p>
            </div>
          ) : error ? (
            <div className="tasks-empty">
              <p style={{ color: '#ef4444' }}>{error}</p>
              <button 
                className="btn btn-outline-secondary btn-sm mt-2"
                onClick={loadData}
              >
                Retry
              </button>
            </div>
          ) : processedTasks.length === 0 ? (
            <div className="tasks-empty">
              <p>No tasks to show</p>
              <span>
                {activeScopeFilter ? 'No tasks in this scope' : 'All caught up!'}
              </span>
            </div>
          ) : (
            <div className="tasks-groups">
              <TaskGroup title="Overdue" tasks={groupedTasks.overdue} className="overdue" />
              <TaskGroup title="Today" tasks={groupedTasks.today} className="today" />
              <TaskGroup title="This Week" tasks={groupedTasks.upcoming} />
              <TaskGroup title="Later" tasks={groupedTasks.later} />
              <TaskGroup title="No Due Date" tasks={groupedTasks.noDue} className="no-due" />
            </div>
          )}
        </div>
      </div>

      {/* Unified Task Detail Modal - for both create and edit */}
      <TaskDetailModal
        show={modalMode !== null}
        onHide={handleCloseModal}
        taskId={selectedTaskId}
        isCreateMode={modalMode === 'create'}
        scopes={scopes}
        spheres={spheres}
        getScopeColor={getScopeColor}
        onUpdate={handleTaskUpdated}
        onDelete={handleTaskDeleted}
        onCreate={handleTaskCreated}
        allTasks={tasks}
      />
    </div>
  );
};

export default TasksPage;
