import React, { useState, useEffect, useMemo } from 'react';
import { Modal } from 'react-bootstrap';
import { eventApiService } from '@/services/eventApiService';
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
 * EventDetailModal - Motion-style event detail view (similar to TaskDetailModal)
 * 
 * Two-panel layout:
 * - Left: Title, description, AI reasoning, activity history
 * - Right: Sphere/Scope, Type, Status, Location, Timing, Attendees
 * 
 * Supports both create mode (eventId=null, isCreateMode=true) and edit mode (eventId provided)
 */

// Event type configuration
const EVENT_TYPE_CONFIG = {
  event: { label: 'Event', icon: 'bi-calendar-event', color: '#6366f1' },
  meeting: { label: 'Meeting', icon: 'bi-people', color: '#3b82f6' },
  reminder: { label: 'Reminder', icon: 'bi-bell', color: '#f59e0b' },
  deadline: { label: 'Deadline', icon: 'bi-exclamation-triangle', color: '#ef4444' },
  work_block: { label: 'Work Block', icon: 'bi-briefcase', color: '#8b5cf6' },
  personal_block: { label: 'Personal Block', icon: 'bi-person', color: '#10b981' },
};

// Status configuration
const STATUS_CONFIG = {
  confirmed: { label: 'Confirmed', icon: 'bi-check-circle', color: '#10b981' },
  tentative: { label: 'Tentative', icon: 'bi-question-circle', color: '#f59e0b' },
  cancelled: { label: 'Cancelled', icon: 'bi-x-circle', color: '#ef4444' },
};

const EventDetailModal = ({
  show,
  onHide,
  eventId = null,
  isCreateMode = false,
  scopes: propScopes = [],
  spheres: propSpheres = [],
  getScopeColor,
  onUpdate,
  onDelete,
  onCreate,
  // For create mode with pre-filled values from calendar drag
  initialDate = null,
  initialStartTime = null,
  initialEndTime = null,
  wantsOptimization = false,
  onToggleWantsOptimization,
}) => {
  // Session tracking
  const { trackChange } = useSession();
  
  // State
  const [event, setEvent] = useState(null);
  const [loading, setLoading] = useState(false);
  const [saving, setSaving] = useState(false);
  const [hasChanges, setHasChanges] = useState(false);
  
  // Entity history from DB
  const [entityHistory, setEntityHistory] = useState([]);
  const [loadingHistory, setLoadingHistory] = useState(false);

  // Form state
  const [form, setForm] = useState({
    title: '',
    description: '',
    location: '',
    startTime: '',
    endTime: '',
    allDay: false,
    eventType: 'event',
    status: 'confirmed',
    sphereId: null,
    scopeId: null,
    externalLink: '',
    recurrenceRule: '',
    attendees: [],
  });

  // Dropdown states
  const [showTypeMenu, setShowTypeMenu] = useState(false);
  const [showStatusMenu, setShowStatusMenu] = useState(false);
  const [showSphereMenu, setShowSphereMenu] = useState(false);
  
  // History expansion
  const [historyExpanded, setHistoryExpanded] = useState(false);
  const [expandedEntries, setExpandedEntries] = useState(new Set());

  // Spheres and scopes from props
  const spheres = propSpheres;
  const scopes = propScopes;

  // Filter scopes by selected sphere
  const filteredScopes = useMemo(() => {
    if (!form.sphereId) return scopes;
    return scopes.filter(s => s.sphereId === form.sphereId);
  }, [scopes, form.sphereId]);

  // Load event data or initialize for create mode
  useEffect(() => {
    console.log('[EventDetailModal] useEffect triggered - show:', show, 'eventId:', eventId, 'isCreateMode:', isCreateMode);
    if (show && eventId && !isCreateMode) {
      console.log('[EventDetailModal] Loading event and history for:', eventId);
      loadEvent();
      loadEventHistory();
      setHistoryExpanded(false);
      setExpandedEntries(new Set());
    } else if (show && isCreateMode) {
      setEvent(null);
      setEntityHistory([]);
      
      // Build initial times from props (use local date formatting to avoid timezone issues)
      let startTimeStr = '';
      let endTimeStr = '';
      
      if (initialDate && initialStartTime) {
        // Format date in local time (YYYY-MM-DD)
        const year = initialDate.getFullYear();
        const month = String(initialDate.getMonth() + 1).padStart(2, '0');
        const day = String(initialDate.getDate()).padStart(2, '0');
        const dateStr = `${year}-${month}-${day}`;
        startTimeStr = `${dateStr}T${initialStartTime}`;
        endTimeStr = initialEndTime ? `${dateStr}T${initialEndTime}` : '';
      }
      
      setForm({
        title: '',
        description: '',
        location: '',
        startTime: startTimeStr,
        endTime: endTimeStr,
        allDay: false,
        eventType: 'event',
        status: 'confirmed',
        sphereId: null,
        scopeId: null,
        externalLink: '',
        recurrenceRule: '',
        attendees: [],
      });
      setHasChanges(false);
      setHistoryExpanded(false);
      setExpandedEntries(new Set());
    }
  }, [show, eventId, isCreateMode, initialDate, initialStartTime, initialEndTime]);

  const loadEvent = async () => {
    setLoading(true);
    try {
      const data = await eventApiService.getById(eventId);
      setEvent(data);
      setForm({
        title: data.title || '',
        description: data.description || '',
        location: data.location || '',
        startTime: data.startTime ? formatDateTimeLocal(data.startTime) : '',
        endTime: data.endTime ? formatDateTimeLocal(data.endTime) : '',
        allDay: data.allDay || false,
        eventType: data.eventType || 'event',
        status: data.status || 'confirmed',
        sphereId: data.sphereId || null,
        scopeId: data.scopeId || null,
        externalLink: data.externalLink || '',
        recurrenceRule: data.recurrenceRule || '',
        attendees: data.attendees || [],
      });
      setHasChanges(false);
    } catch (err) {
      console.error('Failed to load event:', err);
    } finally {
      setLoading(false);
    }
  };
  
  const loadEventHistory = async () => {
    console.log('[EventDetailModal] loadEventHistory called for eventId:', eventId);
    if (!eventId) {
      console.log('[EventDetailModal] No eventId, skipping history load');
      return;
    }
    setLoadingHistory(true);
    try {
      console.log('[EventDetailModal] Fetching history from API...');
      // api.get already returns the data directly (interceptor extracts response.data)
      const historyData = await api.get(`/events/${eventId}/history`);
      console.log('[EventDetailModal] History loaded:', historyData);
      setEntityHistory(historyData || []);
    } catch (err) {
      console.error('[EventDetailModal] Failed to load event history:', err);
      setEntityHistory([]);
    } finally {
      setLoadingHistory(false);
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
    if (!form.title.trim() || !form.startTime) return;

    setSaving(true);
    try {
      const payload = {
        title: form.title,
        description: form.description || null,
        location: form.location || null,
        startTime: form.startTime || null,  // Send local time string as-is (like tasks)
        endTime: form.endTime || null,      // Send local time string as-is (like tasks)
        allDay: form.allDay,
        eventType: form.eventType,
        status: form.status,
        sphereId: form.sphereId || null,
        scopeId: form.scopeId || null,
        externalLink: form.externalLink || null,
        recurrenceRule: form.recurrenceRule || null,
      };

      if (isCreateMode) {
        const created = await eventApiService.create(payload);
        
        trackChange({
          entityType: 'event',
          entityId: created.id || created.event_id,
          action: 'create',
          before: null,
          after: { ...payload, id: created.id || created.event_id },
          scopeId: payload.scopeId,
        });
        
        onCreate?.(created);
        onHide();
      } else {
        const beforeState = event ? { ...event } : null;
        
        await eventApiService.update(eventId, payload);
        
        trackChange({
          entityType: 'event',
          entityId: eventId,
          action: 'update',
          before: beforeState,
          after: { ...beforeState, ...payload, id: eventId },
          scopeId: payload.scopeId || beforeState?.scopeId,
        });
        
        setHasChanges(false);
        // Reload history to show the new changes
        await loadEventHistory();
        onUpdate?.();
      }
    } catch (err) {
      console.error('Failed to save event:', err);
    } finally {
      setSaving(false);
    }
  };

  // Delete event
  const handleDelete = async () => {
    if (!window.confirm('Delete this event?')) return;

    try {
      const beforeState = event ? { ...event } : null;
      
      await eventApiService.delete(eventId);
      
      trackChange({
        entityType: 'event',
        entityId: eventId,
        action: 'delete',
        before: beforeState,
        after: null,
        scopeId: beforeState?.scopeId,
      });
      
      onDelete?.();
      onHide();
    } catch (err) {
      console.error('Failed to delete event:', err);
    }
  };

  // Toggle history entry expansion
  const toggleEntryExpanded = (idx) => {
    setExpandedEntries(prev => {
      const next = new Set(prev);
      if (next.has(idx)) next.delete(idx);
      else next.add(idx);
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
            {!isCreateMode && eventId && onToggleWantsOptimization && (
              <button
                className={`task-modal-argus-toggle ${wantsOptimization ? 'wants-optimization' : ''}`}
                onClick={() => onToggleWantsOptimization?.(eventId, form.scopeId)}
                title={wantsOptimization ? 'Remove from optimization queue' : 'Add to optimization queue'}
              >
                <ArgusIcon 
                  size={20} 
                  variant={wantsOptimization ? 'running' : 'inactive'} 
                />
              </button>
            )}
            <span className="task-modal-v2-type">
              <i className={EVENT_TYPE_CONFIG[form.eventType]?.icon || 'bi-calendar-event'}></i>
              {EVENT_TYPE_CONFIG[form.eventType]?.label || 'Event'}
            </span>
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

        {/* Two-panel layout */}
        <div className="task-modal-v2-body">
          {/* Left Panel - Content */}
          <div className="task-modal-v2-content">
            {/* Title */}
            <input
              type="text"
              className="task-modal-v2-title-input"
              placeholder="Event title..."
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

            {/* Entity History */}
            <div className="task-modal-v2-section task-modal-v2-section-grow">
              <label className="task-modal-v2-label">Change History</label>
              
              {(() => {
                const historyCount = entityHistory?.length || 0;
                const latestEntry = entityHistory?.[0];
                console.log('[EventDetailModal] Rendering history, count:', historyCount, 'data:', entityHistory);
                
                // Get summary of most recent change
                const getLatestSummary = () => {
                  if (loadingHistory) return 'Loading...';
                  if (!latestEntry) return 'No changes yet';
                  
                  const changes = latestEntry.changes || [];
                  const isCreation = changes.length === 1 && changes[0]?.field === 'event' && changes[0]?.from === null;
                  const isCompletion = changes.some(c => c.field === 'status' && (c.to === 'completed' || c.to === 'done' || c.to === 'passed'));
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
                
                // Helper to parse JSON values safely
                const parseValue = (val) => {
                  if (val === null || val === undefined) return null;
                  if (typeof val === 'object') return val;
                  try {
                    return JSON.parse(val);
                  } catch {
                    return val;
                  }
                };
                
                // Helper to format field values for display
                const formatFieldValue = (fieldName, value) => {
                  if (value === null || value === undefined) return '-';
                  
                  // Handle nested objects (like classification with scope_id/sphere_id)
                  if (typeof value === 'object' && value !== null) {
                    if (value.scope_id && value.sphere_id) {
                      const scope = scopes.find(s => s.id === value.scope_id);
                      const sphere = spheres.find(s => s.id === value.sphere_id);
                      return `${sphere?.name || value.sphere_id} / ${scope?.name || value.scope_id}`;
                    }
                    if (value.title) {
                      return value.title;
                    }
                    return JSON.stringify(value);
                  }
                  
                  // Handle specific fields
                  if (fieldName === 'scope_id') {
                    const scope = scopes.find(s => s.id === value);
                    return scope?.name || value;
                  }
                  if (fieldName === 'sphere_id') {
                    const sphere = spheres.find(s => s.id === value);
                    return sphere?.name || value;
                  }
                  if (fieldName === 'status') {
                    return STATUS_CONFIG[value]?.label || value;
                  }
                  if (fieldName === 'event_type') {
                    return EVENT_TYPE_CONFIG[value]?.label || value;
                  }
                  
                  return String(value);
                };
                
                // Check if this is a creation entry (changes array has single 'event' field with from=null)
                const isCreationEntry = (entry) => {
                  const changes = entry.changes || [];
                  return changes.length === 1 && changes[0]?.field === 'event' && changes[0]?.from === null;
                };
                
                // Check if this is a deletion entry
                const isDeletionEntry = (entry) => {
                  const changes = entry.changes || [];
                  return changes.length === 1 && changes[0]?.field === 'event' && changes[0]?.to === null;
                };
                
                // Check if entry marks completion (status changed to 'completed' or 'done')
                const isCompletionEntry = (entry) => {
                  const changes = entry.changes || [];
                  return changes.some(c => 
                    c.field === 'status' && 
                    (c.to === 'completed' || c.to === 'done' || c.to === 'passed')
                  );
                };
                
                // Check if entry marks cancellation
                const isCancellationEntry = (entry) => {
                  const changes = entry.changes || [];
                  return changes.some(c => 
                    c.field === 'status' && c.to === 'cancelled'
                  );
                };
                
                // Simple labels matching task style
                const getChangeLabel = (entry, isAI, isRule) => {
                  if (isCreationEntry(entry)) return 'Created';
                  if (isDeletionEntry(entry)) return 'Deleted';
                  if (isCompletionEntry(entry)) return 'Completed';
                  if (isCancellationEntry(entry)) return 'Cancelled';
                  if (isAI) return 'Updated (Argus AI)';
                  if (isRule) return 'Updated (Rule)';
                  return 'Updated (Manual)';
                };
                
                // Get icon based on entry type
                const getEntryIcon = (entry) => {
                  if (isCreationEntry(entry)) return 'bi-plus-circle';
                  if (isDeletionEntry(entry)) return 'bi-trash';
                  if (isCompletionEntry(entry)) return 'bi-check-circle';
                  if (isCancellationEntry(entry)) return 'bi-x-circle';
                  return 'bi-pencil';
                };
                
                return (
                  <div className="reasoning-history-card">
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
                    
                    {historyExpanded && (
                      <div className="reasoning-history-content">
                        {historyCount > 0 ? (
                          <div className="reasoning-timeline">
                            {entityHistory.map((entry, idx) => {
                              const isExpanded = expandedEntries.has(idx);
                              const isAI = entry.change_source === 'argus-ai';
                              const isRule = entry.change_source === 'rule';
                              const changes = entry.changes || [];
                              const isCreation = isCreationEntry(entry);
                              const isDeletion = isDeletionEntry(entry);
                              const isCompletion = isCompletionEntry(entry);
                              const isCancellation = isCancellationEntry(entry);
                              const entryLabel = getChangeLabel(entry, isAI, isRule);
                              
                              return (
                                <div 
                                  key={entry.changelog_id || idx} 
                                  className={`reasoning-entry ${isExpanded ? 'expanded' : ''} input-${entry.change_source || 'manual'}`}
                                >
                                  <button 
                                    className="reasoning-entry-summary"
                                    onClick={() => toggleEntryExpanded(idx)}
                                  >
                                    <div className="entry-actor">
                                      {isAI && !isCompletion && !isCancellation && !isCreation ? (
                                        <>
                                          <ArgusIcon size={12} className="entry-actor-icon" />
                                          <span>{entryLabel}</span>
                                        </>
                                      ) : (
                                        <>
                                          <i className={`bi ${getEntryIcon(entry)}`}></i>
                                          <span>{entryLabel}</span>
                                        </>
                                      )}
                                    </div>
                                    <span className={`entry-type ${entry.change_source || 'manual'}`}>
                                      {isAI ? (
                                        <>
                                          <ArgusIcon size={12} className="entry-actor-icon me-1" />
                                          by Argus
                                        </>
                                      ) : isRule ? (
                                        <>
                                          <i className="bi bi-gear-fill me-1"></i>
                                          by rule
                                        </>
                                      ) : (
                                        <>
                                          <i className="bi bi-person me-1"></i>
                                          by you
                                        </>
                                      )}
                                    </span>
                                    {!isCreation && !isDeletion && !isCompletion && !isCancellation && changes.length > 0 && (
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
                                  
                                  {isExpanded && (
                                    <div className="reasoning-entry-details">
                                      {entry.reasoning && (
                                        <div className="entry-reasoning">
                                          <strong>Reason:</strong>
                                          <p>{entry.reasoning}</p>
                                        </div>
                                      )}
                                      
                                      {!isCreation && !isDeletion && changes.length > 0 && (
                                        <div className="entry-diff">
                                          {changes.map((change, changeIdx) => (
                                            <div key={changeIdx} className="diff-item diff-changed">
                                              <span className="diff-field">{change.field}</span>
                                              <div className="diff-values">
                                                {change.from !== null && change.from !== undefined && (
                                                  <span className="diff-old">
                                                    <i className="bi bi-dash-circle"></i>
                                                    {formatFieldValue(change.field, change.from)}
                                                  </span>
                                                )}
                                                <span className="diff-new">
                                                  <i className="bi bi-plus-circle"></i>
                                                  {formatFieldValue(change.field, change.to)}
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
                            {loadingHistory ? 'Loading history...' : 'No history recorded yet'}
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
                      <span className="sphere-dot" style={{ background: getSphereColor(selectedSphere) }}></span>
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

            {/* Event Type */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-tag"></i> Type
              </div>
              <div className="task-sidebar-field-value dropdown-wrapper">
                <button
                  className="task-sidebar-select"
                  onClick={() => setShowTypeMenu(!showTypeMenu)}
                  style={{ color: EVENT_TYPE_CONFIG[form.eventType]?.color }}
                >
                  <i className={EVENT_TYPE_CONFIG[form.eventType]?.icon}></i>
                  {EVENT_TYPE_CONFIG[form.eventType]?.label || 'Event'}
                  <i className="bi bi-chevron-down"></i>
                </button>
                {showTypeMenu && (
                  <>
                    <div className="dropdown-backdrop" onClick={() => setShowTypeMenu(false)} />
                    <div className="task-sidebar-dropdown">
                      {Object.entries(EVENT_TYPE_CONFIG).map(([key, config]) => (
                        <button
                          key={key}
                          className={`dropdown-item ${form.eventType === key ? 'active' : ''}`}
                          onClick={() => {
                            updateForm({ eventType: key });
                            setShowTypeMenu(false);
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
                  {STATUS_CONFIG[form.status]?.label || 'Confirmed'}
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
                          onClick={() => {
                            updateForm({ status: key });
                            setShowStatusMenu(false);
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

            {/* Location */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-geo-alt"></i> Location
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="text"
                  className="task-sidebar-input"
                  placeholder="Add location..."
                  value={form.location}
                  onChange={(e) => updateForm({ location: e.target.value })}
                />
              </div>
            </div>

            {/* Start Time */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-calendar-event"></i> Start
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="datetime-local"
                  className="task-sidebar-input"
                  value={form.startTime}
                  onChange={(e) => updateForm({ startTime: e.target.value })}
                />
              </div>
            </div>

            {/* End Time */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-calendar-check"></i> End
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="datetime-local"
                  className="task-sidebar-input"
                  value={form.endTime}
                  onChange={(e) => updateForm({ endTime: e.target.value })}
                />
              </div>
            </div>

            {/* Meeting Link */}
            <div className="task-sidebar-field">
              <div className="task-sidebar-field-label">
                <i className="bi bi-link-45deg"></i> Meeting Link
              </div>
              <div className="task-sidebar-field-value">
                <input
                  type="url"
                  className="task-sidebar-input"
                  placeholder="https://..."
                  value={form.externalLink}
                  onChange={(e) => updateForm({ externalLink: e.target.value })}
                />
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
            disabled={!form.title.trim() || !form.startTime || saving || (!isCreateMode && !hasChanges)}
          >
            {saving ? (
              <>
                <span className="spinner-border spinner-border-sm me-2" />
                Saving...
              </>
            ) : isCreateMode ? (
              'Create Event'
            ) : (
              'Save Changes'
            )}
          </button>
        </div>
      </div>
    </Modal>
  );
};

export default EventDetailModal;
