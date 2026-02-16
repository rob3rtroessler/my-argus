import React, { useState, useEffect, useMemo } from 'react';
import { Modal } from 'react-bootstrap';
import { taskApiService } from '@/services/taskApiService';

/**
 * TaskDetailModal - Motion-style task detail view
 * 
 * Two-panel layout:
 * - Left: Title, description, AI reasoning, activity
 * - Right: Sphere/Scope, Status, Priority, Energy, Duration, Dates, Tags, Blocked By
 * 
 * Supports both create mode (taskId=null, isCreateMode=true) and edit mode (taskId provided)
 */

// Status workflow configuration
const STATUS_CONFIG = {
  pending: { label: 'To Do', icon: 'bi-circle', color: '#6b7280', next: 'in_progress' },
  in_progress: { label: 'In Progress', icon: 'bi-play-circle-fill', color: '#3b82f6', next: 'completed' },
  blocked: { label: 'Blocked', icon: 'bi-x-octagon', color: '#ef4444', next: 'in_progress' },
  completed: { label: 'Done', icon: 'bi-check-circle-fill', color: '#10b981', next: null },
  cancelled: { label: 'Cancelled', icon: 'bi-slash-circle', color: '#9ca3af', next: null },
};

const PRIORITY_CONFIG = {
  low: { label: 'Low', color: '#10b981', icon: 'bi-flag' },
  medium: { label: 'Medium', color: '#f59e0b', icon: 'bi-flag-fill' },
  high: { label: 'High', color: '#f97316', icon: 'bi-flag-fill' },
  urgent: { label: 'Urgent', color: '#ef4444', icon: 'bi-exclamation-triangle-fill' },
};

const ENERGY_CONFIG = {
  high_focus: { label: 'High Focus', icon: 'bi-lightning-charge-fill', color: '#8b5cf6' },
  medium: { label: 'Medium', icon: 'bi-lightning-charge', color: '#6366f1' },
  low_energy: { label: 'Low Energy', icon: 'bi-battery-half', color: '#10b981' },
};

const TaskDetailModal = ({
  show,
  onHide,
  taskId = null,
  isCreateMode = false,
  scopes: propScopes = [],
  spheres: propSpheres = [],
  getScopeColor,
  onUpdate,
  onDelete,
  onCreate,
  allTasks = [], // For blocked-by selector
}) => {
  // State
  const [task, setTask] = useState(null);
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [hasChanges, setHasChanges] = useState(false);

  // Form state - use this for all edits
  const [form, setForm] = useState({
    title: '',
    description: '',
    status: 'pending',
    priority: 'medium',
    energyLevel: null,
    sphereId: null,
    scopeId: null,
    dueDate: '',
    scheduledStart: '',
    scheduledEnd: '',
    estimatedMinutes: '',
    recurrenceRule: '',
    blockedByTaskIds: [],
    tags: [],
    aiGenerated: false,
    aiReasoning: '',
  });

  // Dropdowns state
  const [showStatusMenu, setShowStatusMenu] = useState(false);
  const [showPriorityMenu, setShowPriorityMenu] = useState(false);
  const [showEnergyMenu, setShowEnergyMenu] = useState(false);
  const [showSphereMenu, setShowSphereMenu] = useState(false);
  const [tagInput, setTagInput] = useState('');

  // Use spheres and scopes from props (passed from DashboardLayout context)
  const spheres = propSpheres;
  const scopes = propScopes;

  // Filter scopes by selected sphere
  const filteredScopes = useMemo(() => {
    if (!form.sphereId) return scopes;
    return scopes.filter(s => s.sphereId === form.sphereId);
  }, [scopes, form.sphereId]);

  // Load task data
  useEffect(() => {
    if (show && taskId && !isCreateMode) {
      loadTask();
    } else if (show && isCreateMode) {
      // Reset form for create mode
      setTask(null);
      setForm({
        title: '',
        description: '',
        status: 'pending',
        priority: 'medium',
        energyLevel: null,
        sphereId: null,
        scopeId: null,
        dueDate: '',
        scheduledStart: '',
        scheduledEnd: '',
        estimatedMinutes: '',
        recurrenceRule: '',
        blockedByTaskIds: [],
        tags: [],
        aiGenerated: false,
        aiReasoning: '',
      });
      setHasChanges(false);
    }
  }, [show, taskId, isCreateMode]);

  const loadTask = async () => {
    setLoading(true);
    try {
      const data = await taskApiService.getById(taskId);
      setTask(data);
      // Populate form from task data
      setForm({
        title: data.title || '',
        description: data.description || '',
        status: data.status || 'pending',
        priority: data.priority || 'medium',
        energyLevel: data.energyLevel || null,
        sphereId: data.sphereId || null,
        scopeId: data.scopeId || null,
        dueDate: data.dueDate ? data.dueDate.split('T')[0] : '',
        scheduledStart: data.scheduledStart ? formatDateTimeLocal(data.scheduledStart) : '',
        scheduledEnd: data.scheduledEnd ? formatDateTimeLocal(data.scheduledEnd) : '',
        estimatedMinutes: data.estimatedMinutes || '',
        recurrenceRule: data.recurrenceRule || '',
        blockedByTaskIds: data.blockedByTaskIds || [],
        tags: data.tags || [],
        aiGenerated: data.aiGenerated || false,
        aiReasoning: data.aiReasoning || '',
      });
      setHasChanges(false);
    } catch (err) {
      console.error('Failed to load task:', err);
    } finally {
      setLoading(false);
    }
  };

  // Helpers
  const formatDateTimeLocal = (isoString) => {
    if (!isoString) return '';
    const date = new Date(isoString);
    // Format in LOCAL time for datetime-local input (not UTC)
    const year = date.getFullYear();
    const month = String(date.getMonth() + 1).padStart(2, '0');
    const day = String(date.getDate()).padStart(2, '0');
    const hours = String(date.getHours()).padStart(2, '0');
    const minutes = String(date.getMinutes()).padStart(2, '0');
    return `${year}-${month}-${day}T${hours}:${minutes}`;
  };

  const formatDisplayDate = (dateStr) => {
    if (!dateStr) return 'Not set';
    const date = new Date(dateStr);
    return date.toLocaleDateString('en-US', {
      weekday: 'short',
      month: 'short',
      day: 'numeric',
    });
  };

  const formatDisplayDateTime = (dateStr) => {
    if (!dateStr) return 'Not set';
    const date = new Date(dateStr);
    return date.toLocaleDateString('en-US', {
      weekday: 'short',
      month: 'short',
      day: 'numeric',
      hour: 'numeric',
      minute: '2-digit',
    });
  };

  // Check if task is overdue
  const isOverdue = useMemo(() => {
    if (!form.dueDate || form.status === 'completed' || form.status === 'cancelled') return false;
    return new Date(form.dueDate) < new Date().setHours(0, 0, 0, 0);
  }, [form.dueDate, form.status]);

  // Get sphere/scope info
  const selectedSphere = useMemo(() => {
    return spheres.find(s => s.id === form.sphereId);
  }, [spheres, form.sphereId]);

  const selectedScope = useMemo(() => {
    return scopes.find(s => s.id === form.scopeId);
  }, [scopes, form.scopeId]);

  const getSphereColor = (sphere) => sphere?.color || '#6366f1';
  const getEffectiveScopeColor = (scope) => {
    if (getScopeColor) return getScopeColor(scope);
    if (scope?.color) return scope.color;
    const sphere = spheres.find(s => s.id === scope?.sphereId);
    return sphere?.color || '#6366f1';
  };

  // Form updates
  const updateForm = (updates) => {
    setForm(prev => ({ ...prev, ...updates }));
    setHasChanges(true);
  };

  // Save changes
  const handleSave = async () => {
    if (!form.title.trim()) return;

    setSaving(true);
    try {
      const payload = {
        title: form.title,
        description: form.description || null,
        status: form.status,
        priority: form.priority,
        energyLevel: form.energyLevel || null,
        sphereId: form.sphereId || null,
        scopeId: form.scopeId || null,
        dueDate: form.dueDate || null,
        scheduledStart: form.scheduledStart || null,
        scheduledEnd: form.scheduledEnd || null,
        estimatedMinutes: form.estimatedMinutes ? parseInt(form.estimatedMinutes) : null,
        recurrenceRule: form.recurrenceRule || null,
        blockedByTaskIds: form.blockedByTaskIds.length > 0 ? form.blockedByTaskIds : null,
        tags: form.tags.length > 0 ? form.tags : null,
      };

      if (isCreateMode) {
        const created = await taskApiService.create(payload);
        onCreate?.(created);
        onHide();
      } else {
        await taskApiService.update(taskId, payload);
        setHasChanges(false);
        onUpdate?.();
      }
    } catch (err) {
      console.error('Failed to save task:', err);
    } finally {
      setSaving(false);
    }
  };

  // Delete task
  const handleDelete = async () => {
    if (!window.confirm('Delete this task?')) return;

    try {
      await taskApiService.delete(taskId);
      onDelete?.();
      onHide();
    } catch (err) {
      console.error('Failed to delete task:', err);
    }
  };

  // Status change
  const handleStatusChange = (newStatus) => {
    updateForm({ status: newStatus });
    setShowStatusMenu(false);
  };

  // Quick advance status
  const handleAdvanceStatus = () => {
    const current = STATUS_CONFIG[form.status];
    if (current?.next) {
      updateForm({ status: current.next });
    }
  };

  // Add tag
  const handleAddTag = (e) => {
    if (e.key === 'Enter' && tagInput.trim()) {
      e.preventDefault();
      if (!form.tags.includes(tagInput.trim())) {
        updateForm({ tags: [...form.tags, tagInput.trim()] });
      }
      setTagInput('');
    }
  };

  // Remove tag
  const handleRemoveTag = (tag) => {
    updateForm({ tags: form.tags.filter(t => t !== tag) });
  };

  // Close handler
  const handleClose = () => {
    if (hasChanges && !isCreateMode) {
      if (window.confirm('You have unsaved changes. Discard?')) {
        onHide();
      }
    } else {
      onHide();
    }
  };

  // Render loading state
  if (loading) {
    return (
      <Modal show={show} onHide={handleClose} centered size="lg" className="task-detail-modal-v2">
        <div className="task-modal-v2-loading">
          <div className="spinner-border text-primary" role="status">
            <span className="visually-hidden">Loading...</span>
          </div>
        </div>
      </Modal>
    );
  }

  const accentColor = selectedScope 
    ? getEffectiveScopeColor(selectedScope) 
    : selectedSphere 
      ? getSphereColor(selectedSphere) 
      : '#6366f1';

  return (
    <Modal 
      show={show} 
      onHide={handleClose} 
      centered 
      size="lg" 
      className="task-detail-modal-v2"
      backdrop="static"
    >
      <div className="task-modal-v2" style={{ '--accent-color': accentColor }}>
        {/* Header */}
        <div className="task-modal-v2-header">
          <div className="task-modal-v2-header-left">
            {/* Status indicator / advance button */}
            <button
              className={`task-status-indicator status-${form.status}`}
              onClick={handleAdvanceStatus}
              title={STATUS_CONFIG[form.status]?.next ? `Advance to ${STATUS_CONFIG[STATUS_CONFIG[form.status].next]?.label}` : 'Completed'}
              disabled={!STATUS_CONFIG[form.status]?.next}
            >
              <i className={STATUS_CONFIG[form.status]?.icon || 'bi-circle'}></i>
            </button>
            <span className="task-modal-v2-type">Task</span>
          </div>
          
          <div className="task-modal-v2-header-right">
            {!isCreateMode && (
              <button className="task-modal-v2-action" onClick={handleDelete} title="Delete">
                <i className="bi bi-trash"></i>
              </button>
            )}
            <button className="task-modal-v2-close" onClick={handleClose}>
              <i className="bi bi-x-lg"></i>
            </button>
          </div>
        </div>

        {/* Overdue Warning */}
        {isOverdue && (
          <div className="task-modal-v2-warning">
            <i className="bi bi-exclamation-circle-fill"></i>
            <span>Missed deadline</span>
            <button onClick={() => updateForm({ dueDate: '' })}>Resolve</button>
          </div>
        )}

        {/* Two-panel layout */}
        <div className="task-modal-v2-body">
          {/* Left Panel - Content */}
          <div className="task-modal-v2-content">
            {/* Title */}
            <input
              type="text"
              className="task-modal-v2-title-input"
              placeholder="Task title..."
              value={form.title}
              onChange={(e) => updateForm({ title: e.target.value })}
              autoFocus={isCreateMode}
            />

            {/* Description */}
            <div className="task-modal-v2-section">
              <label className="task-modal-v2-label">Description</label>
              <textarea
                className="task-modal-v2-textarea"
                placeholder="Add details..."
                value={form.description}
                onChange={(e) => updateForm({ description: e.target.value })}
                rows={4}
              />
            </div>

            {/* AI Reasoning (read-only, if present) */}
            {form.aiGenerated && form.aiReasoning && (
              <div className="task-modal-v2-section task-modal-v2-ai">
                <label className="task-modal-v2-label">
                  <i className="bi bi-stars"></i> AI Reasoning
                </label>
                <div className="task-modal-v2-ai-content">
                  {form.aiReasoning}
                </div>
              </div>
            )}

            {/* Tags */}
            <div className="task-modal-v2-section">
              <label className="task-modal-v2-label">Tags</label>
              <div className="task-modal-v2-tags">
                {form.tags.map(tag => (
                  <span key={tag} className="task-tag">
                    {tag}
                    <button onClick={() => handleRemoveTag(tag)}>
                      <i className="bi bi-x"></i>
                    </button>
                  </span>
                ))}
                <input
                  type="text"
                  className="task-tag-input"
                  placeholder="Add tag..."
                  value={tagInput}
                  onChange={(e) => setTagInput(e.target.value)}
                  onKeyDown={handleAddTag}
                />
              </div>
            </div>
          </div>

          {/* Right Panel - Metadata */}
          <div className="task-modal-v2-sidebar">
            {/* Sphere */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-globe2"></i> Sphere
              </div>
              <div className="task-sidebar-field-value dropdown-wrapper">
                <button
                  className="task-sidebar-select"
                  onClick={() => setShowSphereMenu(!showSphereMenu)}
                >
                  {selectedSphere ? (
                    <>
                      <span 
                        className="sphere-dot" 
                        style={{ background: getSphereColor(selectedSphere) }}
                      ></span>
                      {selectedSphere.name}
                    </>
                  ) : (
                    <span className="placeholder">Select sphere...</span>
                  )}
                  <i className="bi bi-chevron-down"></i>
                </button>
                {showSphereMenu && (
                  <>
                    <div className="dropdown-backdrop" onClick={() => setShowSphereMenu(false)} />
                    <div className="task-sidebar-dropdown">
                      <button
                        className={`dropdown-item ${!form.sphereId ? 'active' : ''}`}
                        onClick={() => {
                          updateForm({ sphereId: null, scopeId: null });
                          setShowSphereMenu(false);
                        }}
                      >
                        <span className="sphere-dot" style={{ background: '#9ca3af' }}></span>
                        No sphere
                      </button>
                      {spheres.map(sphere => (
                        <button
                          key={sphere.id}
                          className={`dropdown-item ${form.sphereId === sphere.id ? 'active' : ''}`}
                          onClick={() => {
                            updateForm({ 
                              sphereId: sphere.id, 
                              scopeId: form.scopeId && scopes.find(s => s.id === form.scopeId)?.sphereId === sphere.id 
                                ? form.scopeId 
                                : null 
                            });
                            setShowSphereMenu(false);
                          }}
                        >
                          <span className="sphere-dot" style={{ background: getSphereColor(sphere) }}></span>
                          {sphere.name}
                        </button>
                      ))}
                    </div>
                  </>
                )}
              </div>
            </div>

            {/* Scope */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-folder"></i> Scope
              </div>
              <div className="task-sidebar-field-value">
                <select
                  className="task-sidebar-select native"
                  value={form.scopeId || ''}
                  onChange={(e) => {
                    const scopeId = e.target.value || null;
                    const scope = scopes.find(s => s.id === scopeId);
                    updateForm({ 
                      scopeId,
                      sphereId: scope?.sphereId || form.sphereId 
                    });
                  }}
                >
                  <option value="">No scope</option>
                  {filteredScopes.map(scope => (
                    <option key={scope.id} value={scope.id}>
                      {scope.name}
                    </option>
                  ))}
                </select>
              </div>
            </div>

            <div className="task-sidebar-divider" />

            {/* Status */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-check2-square"></i> Status
              </div>
              <div className="task-sidebar-field-value dropdown-wrapper">
                <button
                  className="task-sidebar-select"
                  onClick={() => setShowStatusMenu(!showStatusMenu)}
                  style={{ color: STATUS_CONFIG[form.status]?.color }}
                >
                  <i className={STATUS_CONFIG[form.status]?.icon}></i>
                  {STATUS_CONFIG[form.status]?.label || 'To Do'}
                  <i className="bi bi-chevron-down"></i>
                </button>
                {showStatusMenu && (
                  <>
                    <div className="dropdown-backdrop" onClick={() => setShowStatusMenu(false)} />
                    <div className="task-sidebar-dropdown">
                      {Object.entries(STATUS_CONFIG).map(([key, config]) => (
                        <button
                          key={key}
                          className={`dropdown-item ${form.status === key ? 'active' : ''}`}
                          onClick={() => handleStatusChange(key)}
                          style={{ color: config.color }}
                        >
                          <i className={config.icon}></i>
                          {config.label}
                        </button>
                      ))}
                    </div>
                  </>
                )}
              </div>
            </div>

            {/* Priority */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-flag"></i> Priority
              </div>
              <div className="task-sidebar-field-value dropdown-wrapper">
                <button
                  className="task-sidebar-select"
                  onClick={() => setShowPriorityMenu(!showPriorityMenu)}
                  style={{ color: PRIORITY_CONFIG[form.priority]?.color }}
                >
                  <i className={PRIORITY_CONFIG[form.priority]?.icon}></i>
                  {PRIORITY_CONFIG[form.priority]?.label || 'Medium'}
                  <i className="bi bi-chevron-down"></i>
                </button>
                {showPriorityMenu && (
                  <>
                    <div className="dropdown-backdrop" onClick={() => setShowPriorityMenu(false)} />
                    <div className="task-sidebar-dropdown">
                      {Object.entries(PRIORITY_CONFIG).map(([key, config]) => (
                        <button
                          key={key}
                          className={`dropdown-item ${form.priority === key ? 'active' : ''}`}
                          onClick={() => {
                            updateForm({ priority: key });
                            setShowPriorityMenu(false);
                          }}
                          style={{ color: config.color }}
                        >
                          <i className={config.icon}></i>
                          {config.label}
                        </button>
                      ))}
                    </div>
                  </>
                )}
              </div>
            </div>

            {/* Energy Level */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-lightning-charge"></i> Energy
              </div>
              <div className="task-sidebar-field-value dropdown-wrapper">
                <button
                  className="task-sidebar-select"
                  onClick={() => setShowEnergyMenu(!showEnergyMenu)}
                  style={{ color: form.energyLevel ? ENERGY_CONFIG[form.energyLevel]?.color : '#9ca3af' }}
                >
                  {form.energyLevel ? (
                    <>
                      <i className={ENERGY_CONFIG[form.energyLevel]?.icon}></i>
                      {ENERGY_CONFIG[form.energyLevel]?.label}
                    </>
                  ) : (
                    <span className="placeholder">Not set</span>
                  )}
                  <i className="bi bi-chevron-down"></i>
                </button>
                {showEnergyMenu && (
                  <>
                    <div className="dropdown-backdrop" onClick={() => setShowEnergyMenu(false)} />
                    <div className="task-sidebar-dropdown">
                      <button
                        className={`dropdown-item ${!form.energyLevel ? 'active' : ''}`}
                        onClick={() => {
                          updateForm({ energyLevel: null });
                          setShowEnergyMenu(false);
                        }}
                      >
                        Not set
                      </button>
                      {Object.entries(ENERGY_CONFIG).map(([key, config]) => (
                        <button
                          key={key}
                          className={`dropdown-item ${form.energyLevel === key ? 'active' : ''}`}
                          onClick={() => {
                            updateForm({ energyLevel: key });
                            setShowEnergyMenu(false);
                          }}
                          style={{ color: config.color }}
                        >
                          <i className={config.icon}></i>
                          {config.label}
                        </button>
                      ))}
                    </div>
                  </>
                )}
              </div>
            </div>

            <div className="task-sidebar-divider" />

            {/* Duration */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-clock"></i> Duration
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="number"
                  className="task-sidebar-input"
                  placeholder="30"
                  value={form.estimatedMinutes}
                  onChange={(e) => updateForm({ estimatedMinutes: e.target.value })}
                />
                <span className="task-sidebar-input-suffix">min</span>
              </div>
            </div>

            {/* Due Date */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-calendar-event"></i> Deadline
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="date"
                  className="task-sidebar-input"
                  value={form.dueDate}
                  onChange={(e) => updateForm({ dueDate: e.target.value })}
                />
              </div>
            </div>

            {/* Scheduled Start */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-calendar-check"></i> Scheduled
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="datetime-local"
                  className="task-sidebar-input"
                  value={form.scheduledStart}
                  onChange={(e) => updateForm({ scheduledStart: e.target.value })}
                />
              </div>
            </div>

            <div className="task-sidebar-divider" />

            {/* Blocked By */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-link-45deg"></i> Blocked By
              </div>
              <div className="task-sidebar-field-value">
                {form.blockedByTaskIds.length > 0 ? (
                  <div className="task-blocked-list">
                    {form.blockedByTaskIds.map(id => {
                      const blockerTask = allTasks.find(t => t.id === id || t.taskId === id);
                      return (
                        <span key={id} className="task-blocker-chip">
                          {blockerTask?.title || `Task #${id}`}
                          <button onClick={() => updateForm({ 
                            blockedByTaskIds: form.blockedByTaskIds.filter(bid => bid !== id) 
                          })}>
                            <i className="bi bi-x"></i>
                          </button>
                        </span>
                      );
                    })}
                  </div>
                ) : (
                  <span className="task-sidebar-placeholder">None</span>
                )}
              </div>
            </div>
          </div>
        </div>

        {/* Footer */}
        <div className="task-modal-v2-footer">
          <button className="btn btn-outline-secondary" onClick={handleClose}>
            {isCreateMode ? 'Cancel' : 'Close'}
          </button>
          <button
            className="btn btn-primary"
            onClick={handleSave}
            disabled={!form.title.trim() || saving || (!isCreateMode && !hasChanges)}
          >
            {saving ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" />
                Saving...
              </>
            ) : isCreateMode ? (
              'Create Task'
            ) : (
              'Save Changes'
            )}
          </button>
        </div>
      </div>
    </Modal>
  );
};

export default TaskDetailModal;
