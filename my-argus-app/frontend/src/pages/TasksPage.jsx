import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext, useSearchParams } from 'react-router-dom';
import { taskApiService } from '@/services/taskApiService';
import TaskDetailModal from '@/components/TaskDetailModal';
import ArgusIcon from '@/components/ArgusIcon';
import { useSession } from '@/context/SessionContext';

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
    getScopeColor,
    openArgusModal,
  } = useOutletContext() || {};
  
  const [searchParams, setSearchParams] = useSearchParams();
  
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

  // Open task from URL query param (e.g., ?taskId=task_78b72498613e or ?taskId=13)
  useEffect(() => {
    const taskIdParam = searchParams.get('taskId');
    if (taskIdParam && !loading) {
      // Support both string IDs (task_xxx) and legacy integer IDs
      const taskId = taskIdParam.startsWith('task_') ? taskIdParam : parseInt(taskIdParam, 10);
      if (taskId && (typeof taskId === 'string' || !isNaN(taskId))) {
        setSelectedTaskId(taskId);
        setModalMode('edit');
        // Clear the query param so refreshing doesn't re-open
        setSearchParams({}, { replace: true });
      }
    }
  }, [searchParams, loading, setSearchParams]);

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

  // Get sphere by ID
  const getSphere = (sphereId) => spheres.find(s => s.id === sphereId);

  // Format duration nicely
  const formatDuration = (minutes) => {
    if (!minutes) return null;
    if (minutes < 60) return `${minutes}m`;
    const hours = Math.floor(minutes / 60);
    const mins = minutes % 60;
    return mins ? `${hours}h ${mins}m` : `${hours}h`;
  };

  // Get optimization status info - now returns Argus variant
  const getOptimizationInfo = (status, wantsOptimization = false) => {
    // If user wants AI optimization, show running Argus
    if (wantsOptimization) {
      return { variant: 'running', label: 'Wants AI Optimization', color: '#8b5cf6' };
    }
    
    switch (status) {
      case 'ai_optimized':
        return { variant: 'active', label: 'AI Optimized', color: '#8b5cf6' };
      case 'manual_override':
        return { variant: 'overridden', label: 'Manual Override', color: '#f59e0b' };
      case 'ai_acknowledged':
        return { variant: 'acknowledged', label: 'AI Acknowledged', color: '#10b981' };
      case 'manual_init':
      default:
        return { variant: 'inactive', label: 'Manual Draft', color: '#6b7280' };
    }
  };

  // Status labels for display
  const STATUS_LABELS = {
    pending: 'To Do',
    in_progress: 'In Progress',
    completed: 'Done',
    blocked: 'Blocked',
    cancelled: 'Cancelled',
  };

  // Use session for optimization queue (persists across refresh via localStorage)
  const { 
    toggleOptimizationFlag, 
    isOptimizationFlagged, 
    optimizationQueueCount,
    sessionSummary,
  } = useSession();

  // Toggle wants optimization flag (uses session context)
  // Pass scopeId so we get full scope context for AI
  const handleToggleWantsOptimization = (e, task) => {
    e.stopPropagation(); // Don't open modal
    toggleOptimizationFlag('task', task.id, task.scopeId);
  };

  // Check if a task wants optimization
  const taskWantsOptimization = (taskId) => isOptimizationFlagged('task', taskId);

  // Handle "GO ARGUS" - open the session modal
  const handleGoArgus = () => {
    openArgusModal();
  };

  const TaskItem = ({ task }) => {
    const scope = getScope(task.scopeId);
    const sphere = getSphere(task.sphereId);
    const scopeColor = scope ? (getScopeColor ? getScopeColor(scope) : scope.color) : null;
    const wantsOpt = taskWantsOptimization(task.id);
    const optInfo = getOptimizationInfo(task.optimizationStatus, wantsOpt);
    
    return (
      <div 
        className={`task-row ${task.completed ? 'completed' : ''} priority-${task.priority} status-${task.status}`}
        style={scopeColor ? { '--task-scope-color': scopeColor } : undefined}
        onClick={() => handleOpenEditModal(task.id)}
      >
        {/* Left indicator: Argus AI state - clickable to toggle wants optimization */}
        <div className="task-left-indicators">
          <button 
            className={`task-ai-indicator opt-${wantsOpt ? 'wants' : (task.optimizationStatus || 'manual_init')}`}
            title={wantsOpt ? 'Click to remove from optimization queue' : 'Click to add to optimization queue'}
            onClick={(e) => handleToggleWantsOptimization(e, task)}
          >
            <ArgusIcon size={18} variant={optInfo.variant} />
          </button>
        </div>

        {/* Main content */}
        <div className="task-content">
          <div className="task-title-row">
            <span className="task-title">{task.title}</span>
          </div>
          
          {/* Classification: Sphere → Scope */}
          <div className="task-classification">
            {sphere && (
              <span className="task-sphere" style={{ color: sphere.color }}>
                <i className={sphere.icon}></i>
                {sphere.name}
              </span>
            )}
            {sphere && scope && <span className="task-separator">›</span>}
            {scope && (
              <span 
                className="task-scope"
                style={{ color: scopeColor }}
              >
                {scope.name}
              </span>
            )}
          </div>
        </div>

        {/* Metadata badges */}
        <div className="task-meta">
          {/* Due date */}
          {task.dueDate && (
            <span className={`task-badge task-due ${new Date(task.dueDate) < today ? 'overdue' : ''}`} title="Due date">
              <i className="bi bi-flag"></i>
              {formatDueDate(task.dueDate)}
            </span>
          )}
          
          {/* Duration */}
          {task.estimatedMinutes && (
            <span className="task-badge task-duration" title="Estimated duration">
              <i className="bi bi-clock"></i>
              {formatDuration(task.estimatedMinutes)}
            </span>
          )}
          
          {/* Scheduled */}
          {task.scheduledStart && (
            <span className="task-badge task-scheduled" title="Scheduled">
              <i className="bi bi-calendar-check"></i>
              {new Date(task.scheduledStart).toLocaleDateString('en-US', { 
                month: 'short', 
                day: 'numeric',
                hour: 'numeric',
                minute: '2-digit'
              })}
            </span>
          )}
          
          {/* Energy level */}
          {task.energyLevel && (
            <span 
              className={`task-badge task-energy task-energy-${task.energyLevel}`}
              title={task.energyLevel === 'high_focus' ? 'High Focus' : task.energyLevel === 'low_energy' ? 'Low Energy' : 'Medium Energy'}
            >
              <i className={
                task.energyLevel === 'high_focus' ? 'bi bi-lightning-charge-fill' :
                task.energyLevel === 'low_energy' ? 'bi bi-battery-half' :
                'bi bi-lightning-charge'
              }></i>
            </span>
          )}
        </div>

        {/* Status badge on the right */}
        <div className={`task-status-pill status-${task.status}`}>
          {STATUS_LABELS[task.status] || 'To Do'}
        </div>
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

            {/* GO ARGUS Button - show when there's session activity */}
            {(optimizationQueueCount > 0 || sessionSummary.changeCount > 0) && (
              <button 
                className="action-badge argus-go-button"
                onClick={handleGoArgus}
                title={`${sessionSummary.changeCount} changes tracked, ${optimizationQueueCount} tasks to optimize`}
              >
                <ArgusIcon size={16} variant="running" />
                <span>GO ARGUS</span>
                <span className="argus-queue-count">
                  {optimizationQueueCount > 0 ? optimizationQueueCount : sessionSummary.changeCount}
                </span>
              </button>
            )}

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
        wantsOptimization={selectedTaskId ? taskWantsOptimization(selectedTaskId) : false}
        onToggleWantsOptimization={(taskId, scopeId) => toggleOptimizationFlag('task', taskId, scopeId)}
      />
    </div>
  );
};

export default TasksPage;
