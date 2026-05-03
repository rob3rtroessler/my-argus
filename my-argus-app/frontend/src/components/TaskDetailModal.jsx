import React, { useState, useEffect, useMemo } from 'react';
import { Modal } from 'react-bootstrap';
import { taskApiService } from '@/services/taskApiService';
import api from '@/services/api';
import ArgusIcon from '@/components/ArgusIcon';
import { useSession } from '@/context/SessionContext';

// Parse a datetime string as LOCAL time (not UTC)
const parseLocalTime = (dateStr) => {
  if (!dateStr) return null;
  const cleaned = String(dateStr).replace(/Z$/, '').replace(/[+-]\d{2}:\d{2}$/, '');
  const normalized = cleaned.replace(' ', 'T');
  const match = normalized.match(/(\d{4})-(\d{2})-(\d{2})T?(\d{2})?:?(\d{2})?:?(\d{2})?/);
  if (match) {
    const [, year, month, day, hour = '0', min = '0', sec = '0'] = match;
    return new Date(+year, +month - 1, +day, +hour, +min, +sec);
  }
  return new Date(dateStr);
};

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
  wantsOptimization = false, // From parent - session-only state
  onToggleWantsOptimization, // Callback to toggle wants optimization
}) => {
  // Session tracking
  const { trackChange } = useSession();
  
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
    optimizationStatus: 'manual_init',
    reasoningHistory: [],
  });

  // Dropdowns state
  const [showStatusMenu, setShowStatusMenu] = useState(false);
  const [showPriorityMenu, setShowPriorityMenu] = useState(false);
  const [showEnergyMenu, setShowEnergyMenu] = useState(false);
  const [showSphereMenu, setShowSphereMenu] = useState(false);
  const [tagInput, setTagInput] = useState('');
  
  // Reasoning history expansion state
  const [historyExpanded, setHistoryExpanded] = useState(false);
  const [expandedEntries, setExpandedEntries] = useState(new Set());
  
  // Entity history from changelog API
  const [entityHistory, setEntityHistory] = useState([]);
  const [loadingHistory, setLoadingHistory] = useState(false);

  // Use spheres and scopes from props (passed from DashboardLayout context)
  const spheres = propSpheres;
  const scopes = propScopes;

  // Filter scopes by selected sphere
  const filteredScopes = useMemo(() => {
    if (!form.sphereId) return scopes;
    return scopes.filter(s => s.sphereId === form.sphereId);
  }, [scopes, form.sphereId]);

  // Load task history from changelog API
  const loadHistory = async (id) => {
    if (!id) return;
    setLoadingHistory(true);
    try {
      console.log('[TaskDetailModal] Fetching history from API for:', id);
      const historyData = await api.get(`/tasks/${id}/history`);
      console.log('[TaskDetailModal] History loaded:', historyData);
      setEntityHistory(historyData?.history || []);
    } catch (err) {
      console.error('[TaskDetailModal] Failed to load task history:', err);
      setEntityHistory([]);
    } finally {
      setLoadingHistory(false);
    }
  };

  // Load task data
  useEffect(() => {
    if (show && taskId && !isCreateMode) {
      loadTask();
      loadHistory(taskId);
      // Reset expansion states when opening a different task
      setHistoryExpanded(false);
      setExpandedEntries(new Set());
      setEntityHistory([]);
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
        optimizationStatus: 'manual_init',
        reasoningHistory: [],
      });
      setHasChanges(false);
      // Reset expansion states
      setHistoryExpanded(false);
      setExpandedEntries(new Set());
      setEntityHistory([]);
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
        dueDate: data.dueDate ? formatDateTimeLocal(data.dueDate) : '',
        scheduledStart: data.scheduledStart ? formatDateTimeLocal(data.scheduledStart) : '',
        scheduledEnd: data.scheduledEnd ? formatDateTimeLocal(data.scheduledEnd) : '',
        estimatedMinutes: data.estimatedMinutes || '',
        recurrenceRule: data.recurrenceRule || '',
        blockedByTaskIds: data.blockedByTaskIds || [],
        tags: data.tags || [],
        aiGenerated: data.aiGenerated || false,
        aiReasoning: data.aiReasoning || '',
        optimizationStatus: data.optimizationStatus || 'manual_init',
        reasoningHistory: data.reasoningHistory || [],
      });
      setHasChanges(false);
    } catch (err) {
      console.error('Failed to load task:', err);
    } finally {
      setLoading(false);
    }
  };

  // Helpers - format datetime for datetime-local input
  const formatDateTimeLocal = (isoString) => {
    if (!isoString) return '';
    const date = parseLocalTime(isoString);
    if (!date) return '';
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
  // Not overdue if: completed, cancelled, no deadline, or scheduled to finish before deadline
  const isOverdue = useMemo(() => {
    if (!form.dueDate || form.status === 'completed' || form.status === 'cancelled') return false;
    
    const dueDateTime = parseLocalTime(form.dueDate);
    if (!dueDateTime) return false;
    
    const now = new Date();
    
    // If deadline is in the future, not overdue
    if (dueDateTime > now) return false;
    
    // If task is scheduled and the scheduled end is before the deadline, 
    // it's planned to be done on time - don't show as overdue
    if (form.scheduledEnd) {
      const scheduledEndTime = parseLocalTime(form.scheduledEnd);
      if (scheduledEndTime && scheduledEndTime <= dueDateTime) {
        return false; // Scheduled to complete before deadline
      }
    }
    
    // Deadline passed and not scheduled appropriately
    return true;
  }, [form.dueDate, form.scheduledEnd, form.status]);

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
        
        // Track the create in session
        trackChange({
          entityType: 'task',
          entityId: created.id,
          action: 'create',
          before: null,
          after: { ...payload, id: created.id },
          scopeId: payload.scopeId,
        });
        
        onCreate?.(created);
        onHide();
      } else {
        // Capture before state for tracking
        const beforeState = task ? { ...task } : null;
        
        await taskApiService.update(taskId, payload);
        
        // Track the update in session
        trackChange({
          entityType: 'task',
          entityId: taskId,
          action: 'update',
          before: beforeState,
          after: { ...beforeState, ...payload, id: taskId },
          scopeId: payload.scopeId || beforeState?.scopeId,
        });
        
        setHasChanges(false);
        // Reload history to show the new change
        loadHistory(taskId);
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
      // Capture before state for tracking
      const beforeState = task ? { ...task } : null;
      
      await taskApiService.delete(taskId);
      
      // Track the delete in session
      trackChange({
        entityType: 'task',
        entityId: taskId,
        action: 'delete',
        before: beforeState,
        after: null,
        scopeId: beforeState?.scopeId,
      });
      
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

  // Toggle history entry expansion
  const toggleEntryExpanded = (idx) => {
    setExpandedEntries(prev => {
      const next = new Set(prev);
      if (next.has(idx)) {
        next.delete(idx);
      } else {
        next.add(idx);
      }
      return next;
    });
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
            {/* Argus AI toggle - session-only, controlled by parent */}
            {!isCreateMode && taskId && (
              <button
                className={`task-modal-argus-toggle ${wantsOptimization ? 'wants-optimization' : ''} opt-${form.optimizationStatus}`}
                onClick={() => onToggleWantsOptimization?.(taskId, form.scopeId)}
                title={wantsOptimization ? 'Remove from optimization queue' : 'Add to optimization queue'}
              >
                <ArgusIcon 
                  size={20} 
                  variant={wantsOptimization ? 'running' : 
                    form.optimizationStatus === 'ai_optimized' ? 'active' :
                    form.optimizationStatus === 'manual_override' ? 'overridden' :
                    form.optimizationStatus === 'ai_acknowledged' ? 'acknowledged' :
                    'inactive'
                  } 
                />
              </button>
            )}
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

            {/* Change History - at bottom to use remaining space */}
            <div className="task-modal-v2-section task-modal-v2-section-grow">
              <label className="task-modal-v2-label">Change History</label>
              
              {/* Expandable History Card */}
              {(() => {
                // Use entityHistory from changelog API (already in newest-first order)
                const historyCount = entityHistory?.length || 0;
                const latestEntry = entityHistory?.[0];
                
                // Get summary of most recent change
                const getLatestSummary = () => {
                  if (loadingHistory) return 'Loading...';
                  if (!latestEntry) return 'No changes yet';
                  
                  const changes = latestEntry.changes || [];
                  const isCreation = changes.length === 1 && changes[0]?.field === 'task' && changes[0]?.from === null;
                  const isCompletion = changes.some(c => c.field === 'status' && c.to === 'completed');
                  const isCancellation = changes.some(c => c.field === 'status' && c.to === 'cancelled');
                  const isArgus = latestEntry.change_source === 'argus-ai';
                  
                  let action = 'Updated (Manual)';
                  if (isCreation) action = 'Created';
                  else if (isCompletion) action = 'Completed';
                  else if (isCancellation) action = 'Cancelled';
                  else if (isArgus) action = 'Updated (Argus AI)';
                  
                  const timeAgo = latestEntry.created_at 
                    ? new Date(latestEntry.created_at).toLocaleString('en-US', { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' })
                    : '';
                  const by = isArgus ? 'Argus' : 'you';
                  
                  return `${action} ${timeAgo} by ${by}`;
                };
                
                return (
                  <div className="reasoning-history-card">
                    {/* Header - always visible, clickable to expand */}
                    <button 
                      className={`reasoning-history-header ${historyExpanded ? 'expanded' : ''}`}
                      onClick={() => setHistoryExpanded(!historyExpanded)}
                    >
                      <div className="reasoning-status-badge" style={{ '--status-color': '#6366f1' }}>
                        <i className="bi bi-clock-history"></i>
                        <span>Change History</span>
                      </div>
                      <div className="reasoning-history-meta">
                        <span className="history-summary">{getLatestSummary()}</span>
                        <span className="history-count">({historyCount})</span>
                        <i className={`bi bi-chevron-${historyExpanded ? 'up' : 'down'}`}></i>
                      </div>
                    </button>
                    
                    {/* Expanded Content */}
                    {historyExpanded && (
                      <div className="reasoning-history-content">
                        {/* Reset button if manual override */}
                        {form.optimizationStatus === 'manual_override' && (
                          <button 
                            className="reasoning-reset-btn"
                            onClick={() => updateForm({ optimizationStatus: 'manual_init' })}
                          >
                            <i className="bi bi-arrow-counterclockwise"></i>
                            Reset for AI Optimization
                          </button>
                        )}
                        
                        {/* Legacy AI Reasoning */}
                        {form.aiGenerated && form.aiReasoning && (
                          <div className="reasoning-legacy">
                            <i className="bi bi-stars"></i> {form.aiReasoning}
                          </div>
                        )}
                        
                        {/* History Timeline */}
                        {loadingHistory ? (
                          <div className="reasoning-empty">Loading history...</div>
                        ) : historyCount > 0 ? (
                          <div className="reasoning-timeline">
                            {entityHistory.map((entry, idx) => {
                              const isExpanded = expandedEntries.has(idx);
                              const isArgus = entry.change_source === 'argus-ai';
                              const isRule = entry.change_source === 'rule';
                              const changes = entry.changes || [];
                              const isCreation = changes.length === 1 && changes[0]?.field === 'task' && changes[0]?.from === null;
                              const isCompletion = changes.some(c => c.field === 'status' && c.to === 'completed');
                              const isCancellation = changes.some(c => c.field === 'status' && c.to === 'cancelled');
                              
                              // Determine label and icon
                              let entryLabel = 'Updated (Manual)';
                              let entryIcon = 'bi-pencil';
                              if (isCreation) {
                                entryLabel = 'Created';
                                entryIcon = 'bi-plus-circle';
                              } else if (isCompletion) {
                                entryLabel = 'Completed';
                                entryIcon = 'bi-check-circle';
                              } else if (isCancellation) {
                                entryLabel = 'Cancelled';
                                entryIcon = 'bi-x-circle';
                              } else if (isArgus) {
                                entryLabel = 'Updated (Argus AI)';
                              } else if (isRule) {
                                entryLabel = 'Updated (Rule)';
                                entryIcon = 'bi-gear';
                              }
                              
                              return (
                                <div 
                                  key={entry.changelog_id || idx} 
                                  className={`reasoning-entry ${isExpanded ? 'expanded' : ''} input-${entry.change_source || 'manual'}`}
                                >
                                  {/* Entry Summary Row - always visible */}
                                  <button 
                                    className="reasoning-entry-summary"
                                    onClick={() => toggleEntryExpanded(idx)}
                                  >
                                    <div className="entry-actor">
                                      {isArgus && !isCompletion && !isCancellation ? (
                                        <>
                                          <ArgusIcon size={12} className="entry-actor-icon" />
                                          <span>{entryLabel}</span>
                                        </>
                                      ) : (
                                        <>
                                          <i className={`bi ${entryIcon}`}></i>
                                          <span>{entryLabel}</span>
                                        </>
                                      )}
                                    </div>
                                    <span className={`entry-type ${entry.change_source}`}>
                                      {isCreation ? 'by you' : isArgus ? 'by Argus' : isRule ? 'by rule' : 'by you'}
                                    </span>
                                    {changes.length > 0 && !isCreation && !isCompletion && !isCancellation && (
                                      <span className="entry-changes-count">
                                        {changes.length} field{changes.length !== 1 ? 's' : ''}
                                      </span>
                                    )}
                                    <span className="entry-time">
                                      {entry.created_at ? new Date(entry.created_at).toLocaleString('en-US', {
                                        month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit'
                                      }) : ''}
                                    </span>
                                    <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'} entry-expand-icon`}></i>
                                  </button>
                                  
                                  {/* Entry Details - visible when expanded */}
                                  {isExpanded && (
                                    <div className="reasoning-entry-details">
                                      {/* Reasoning text */}
                                      {entry.reasoning && (
                                        <div className="entry-reasoning">
                                          <strong>Reasoning:</strong>
                                          <p>{entry.reasoning}</p>
                                        </div>
                                      )}
                                      
                                      {/* Diff-style changes */}
                                      {changes.length > 0 && !isCreation && (
                                        <div className="entry-diff">
                                          {changes.map((change, changeIdx) => (
                                            <div 
                                              key={changeIdx} 
                                              className="diff-item diff-changed"
                                            >
                                              <span className="diff-field">{change.field}</span>
                                              <div className="diff-values">
                                                {change.from !== null && change.from !== undefined && (
                                                  <span className="diff-old">
                                                    <i className="bi bi-dash-circle"></i>
                                                    {typeof change.from === 'object' ? JSON.stringify(change.from) : String(change.from)}
                                                  </span>
                                                )}
                                                <span className="diff-new">
                                                  <i className="bi bi-plus-circle"></i>
                                                  {typeof change.to === 'object' ? JSON.stringify(change.to) : String(change.to)}
                                                </span>
                                              </div>
                                            </div>
                                          ))}
                                        </div>
                                      )}
                                    </div>
                                  )}
                                </div>
                              );
                            })}
                          </div>
                        ) : (
                          <div className="reasoning-empty">
                            No history recorded yet
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                );
              })()}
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
                  type="datetime-local"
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
