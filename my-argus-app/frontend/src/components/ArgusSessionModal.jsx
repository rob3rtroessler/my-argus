/**
 * ArgusSessionModal - Full-screen modal for running Argus AI optimization
 * 
 * Layout:
 * - Before running: Expandable sections showing context being passed to AI
 * - During/After running: Split view with decisions on left, Chain of Thought on right
 * 
 * Features:
 * 1. Expandable context preview sections (changes, scopes, tasks, tokens, context, etc.)
 * 2. Live Chain of Thought panel with subtle styling
 * 3. Decisions displayed as task-like cards
 * 4. Link to Decisions page for accessing past runs
 */

import React, { useState, useMemo, useEffect, useCallback, useRef } from 'react';
import { Modal } from 'react-bootstrap';
import { useNavigate } from 'react-router-dom';
import { useSession } from '@/context/SessionContext';
import ArgusIcon from '@/components/ArgusIcon';
import { taskApiService } from '@/services/taskApiService';
import { eventApiService } from '@/services/eventApiService';
import api, { argusApi } from '@/services/api';

const ArgusSessionModal = ({ show, onHide, scopes = [], spheres = [] }) => {
  const navigate = useNavigate();
  const { 
    sessionSummary, 
    session, 
    assembleFullContext,
    clearSession,
    optimizationQueueCount,
  } = useSession();
  
  const [isLoading, setIsLoading] = useState(false);
  const [isOptimizing, setIsOptimizing] = useState(false);
  const [hasStartedRun, setHasStartedRun] = useState(false);
  const [aiResponse, setAiResponse] = useState(null);
  const [aiError, setAiError] = useState(null);
  const [savedRunId, setSavedRunId] = useState(null);
  
  // Activity/CoT log entries
  const [activityLog, setActivityLog] = useState([]);
  const logEndRef = useRef(null);
  
  // Expandable sections state
  const [expandedSections, setExpandedSections] = useState({
    changes: false,
    scopes: false,
    tasks: false,
    events: false,
    messages: false,
    notes: false,
    context: false,
    tokens: false,
  });
  
  // Full JSON viewer modal
  const [showFullJson, setShowFullJson] = useState(false);
  
  const [contextData, setContextData] = useState({
    tasks: [],
    events: [],
    messages: [],
    notes: [],
    calendarWindow: [],  // All events for next 14 days
    recentDecisions: [], // Recent Argus decisions for learning
    linkedDocuments: [], // Linked Google Docs/Sheets
    contextItems: [],    // Principles, intentions, style, reasoning, references
  });
  
  // Auto-scroll CoT log
  useEffect(() => {
    if (logEndRef.current) {
      logEndRef.current.scrollIntoView({ behavior: 'smooth' });
    }
  }, [activityLog]);
  
  // Fetch all context data when modal opens
  useEffect(() => {
    console.log('[ArgusSessionModal] useEffect triggered - show:', show, 'touchedScopeIds:', Array.from(session.touchedScopeIds));
    if (show && session.touchedScopeIds.size > 0) {
      console.log('[ArgusSessionModal] Fetching data for scopes:', Array.from(session.touchedScopeIds));
      setIsLoading(true);
      // Calculate date range for calendar window (next 14 days)
      const today = new Date();
      const twoWeeksFromNow = new Date(today);
      twoWeeksFromNow.setDate(today.getDate() + 14);
      
      // Use Promise.allSettled to handle partial failures gracefully
      Promise.allSettled([
        taskApiService.getAll({ include_completed: true }),
        eventApiService.getAll(),
        api.get('/messages', { params: { limit: 200 } }),  // Backend max is 200
        // Calendar window: ALL events for next 14 days (regardless of scope)
        eventApiService.getAll({ 
          start_after: today.toISOString(),
          start_before: twoWeeksFromNow.toISOString(),
        }),
        // Recent Argus decisions (to learn from user's accept/reject patterns)
        argusApi.getDecisions(50).catch(() => ({ decisions: [] })),
        // Linked documents with content (Google Docs/Sheets) for AI context
        // Filter by touched scopes for relevance
        api.get('/documents/context', { 
          params: { 
            scope_ids: Array.from(session.touchedScopeIds).join(',') || undefined 
          } 
        }).catch(() => ({ documents: [] })),
        // Context items (values, principles, intentions, reasoning, style)
        api.get('/context?is_active=true').catch(() => []),
      ])
        .then(([tasksSettled, eventsSettled, messagesSettled, calendarSettled, decisionsSettled, docsSettled, contextSettled]) => {
          // Extract results, using empty arrays for failed requests
          const tasksResult = tasksSettled.status === 'fulfilled' ? tasksSettled.value : [];
          const eventsResult = eventsSettled.status === 'fulfilled' ? eventsSettled.value : [];
          const messagesResult = messagesSettled.status === 'fulfilled' ? messagesSettled.value : { messages: [] };
          const calendarResult = calendarSettled.status === 'fulfilled' ? calendarSettled.value : [];
          const decisionsResult = decisionsSettled.status === 'fulfilled' ? decisionsSettled.value : { decisions: [] };
          const docsResult = docsSettled.status === 'fulfilled' ? (docsSettled.value?.documents || []) : [];
          const contextResult = contextSettled.status === 'fulfilled' ? (contextSettled.value?.data || contextSettled.value || []) : [];
          
          // Log any failures
          if (tasksSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Tasks fetch failed:', tasksSettled.reason);
          }
          if (eventsSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Events fetch failed:', eventsSettled.reason);
          }
          if (messagesSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Messages fetch failed:', messagesSettled.reason);
          }
          if (calendarSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Calendar window fetch failed:', calendarSettled.reason);
          }
          if (decisionsSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Recent decisions fetch failed:', decisionsSettled.reason);
          }
          if (docsSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Linked documents fetch failed:', docsSettled.reason);
          }
          if (contextSettled.status === 'rejected') {
            console.error('[ArgusSessionModal] Context items fetch failed:', contextSettled.reason);
          }
          
          // DEBUG: Log raw API responses
          console.log('=== RAW API RESPONSES ===');
          console.log('[RAW] tasksResult:', tasksResult);
          console.log('[RAW] eventsResult:', eventsResult);
          console.log('[RAW] messagesResult:', messagesResult);
          
          // Transform messages to camelCase for consistency with tasks/events
          const transformedMessages = (messagesResult?.messages || []).map(m => ({
            ...m,
            id: m.message_id,
            scopeId: m.scope_id,
            sphereId: m.sphere_id,
            messageId: m.message_id,
            threadId: m.thread_id,
            fromEmail: m.from_email,
            fromName: m.from_name,
          }));
          
          // DEBUG: Log ALL fetched data
          console.log('=== ARGUS DATA FETCH DEBUG ===');
          console.log('[ArgusSessionModal] Tasks fetched:', tasksResult?.length || 0);
          console.log('[ArgusSessionModal] Tasks by scopeId:', 
            (tasksResult || []).reduce((acc, t) => {
              const key = t.scopeId || 'NO_SCOPE';
              acc[key] = (acc[key] || 0) + 1;
              return acc;
            }, {})
          );
          console.log('[ArgusSessionModal] Events fetched:', eventsResult?.length || 0);
          console.log('[ArgusSessionModal] Events by scopeId:', 
            (eventsResult || []).reduce((acc, e) => {
              const key = e.scopeId || 'NO_SCOPE';
              acc[key] = (acc[key] || 0) + 1;
              return acc;
            }, {})
          );
          console.log('[ArgusSessionModal] Messages fetched:', transformedMessages.length);
          console.log('[ArgusSessionModal] Messages by scopeId:', 
            transformedMessages.reduce((acc, m) => {
              const key = m.scopeId || 'NO_SCOPE';
              acc[key] = (acc[key] || 0) + 1;
              return acc;
            }, {})
          );
          console.log('[ArgusSessionModal] Touched scope IDs:', Array.from(session.touchedScopeIds));
          console.log('=== END DEBUG ===');
          
          setContextData({
            tasks: tasksResult || [],
            events: eventsResult || [],
            messages: transformedMessages,
            notes: [],
            calendarWindow: calendarResult || [],
            recentDecisions: decisionsResult?.decisions || decisionsResult || [],
            linkedDocuments: docsResult || [],
            contextItems: contextResult,
          });
        })
        .finally(() => {
          setIsLoading(false);
        });
    }
  }, [show, session.touchedScopeIds.size, Array.from(session.touchedScopeIds).join(',')]);
  
  // Reset state when modal closes
  useEffect(() => {
    if (!show) {
      setTimeout(() => {
        if (!show) {
          setAiResponse(null);
          setAiError(null);
          setActivityLog([]);
          setHasStartedRun(false);
          setExpandedSections({
            changes: false,
            scopes: false,
            tasks: false,
            events: false,
            messages: false,
            notes: false,
            context: false,
            tokens: false,
          });
        }
      }, 300);
    }
  }, [show]);
  
  // Assemble the full context
  const fullContext = useMemo(() => {
    if (!show || isLoading) return null;
    return assembleFullContext(
      scopes, 
      spheres, 
      contextData.tasks, 
      contextData.events, 
      contextData.messages,
      contextData.calendarWindow,
      contextData.recentDecisions,
      contextData.linkedDocuments,
      contextData.contextItems
    );
  }, [show, isLoading, scopes, spheres, contextData, assembleFullContext]);
  
  // Calculate context stats
  const contextStats = useMemo(() => {
    if (!fullContext) return null;
    const jsonStr = JSON.stringify(fullContext, null, 2);
    const jsonSize = jsonStr.length;
    const estimatedTokens = Math.ceil(jsonSize / 4);
    return {
      estimatedTokens,
      jsonStr,
      jsonSize,
      scopeCount: fullContext.scopes?.length || 0,
      taskCount: fullContext.scopes?.reduce((sum, s) => sum + (s.all_tasks?.length || 0), 0) || 0,
      eventCount: fullContext.scopes?.reduce((sum, s) => sum + (s.events?.length || 0), 0) || 0,
      messageCount: fullContext.scopes?.reduce((sum, s) => sum + (s.messages?.length || 0), 0) || 0,
      noteCount: fullContext.scopes?.reduce((sum, s) => sum + (s.notes?.length || 0), 0) || 0,
    };
  }, [fullContext]);
  
  // Get touched scopes with details
  const touchedScopes = useMemo(() => {
    if (!scopes.length) return [];
    return Array.from(session.touchedScopeIds).map(id => {
      const scope = scopes.find(s => s.id === id || s.scope_id === id);
      const sphere = scope ? spheres.find(sp => sp.sphere_id === scope.sphere_id) : null;
      return {
        id,
        name: scope?.name || scope?.scope_name || 'Unknown',
        color: sphere?.color || scope?.color || '#6b7280',
        sphereName: sphere?.name || 'Unknown',
      };
    });
  }, [scopes, spheres, session.touchedScopeIds]);
  
  // Get tasks for touched scopes
  const scopeTasks = useMemo(() => {
    const scopeIds = Array.from(session.touchedScopeIds);
    return contextData.tasks.filter(t => scopeIds.includes(t.scopeId));
  }, [contextData.tasks, session.touchedScopeIds]);
  
  // Get events for touched scopes
  const scopeEvents = useMemo(() => {
    const scopeIds = Array.from(session.touchedScopeIds);
    return contextData.events.filter(e => scopeIds.includes(e.scopeId));
  }, [contextData.events, session.touchedScopeIds]);
  
  // Toggle section expansion
  const toggleSection = (section) => {
    setExpandedSections(prev => ({ ...prev, [section]: !prev[section] }));
  };
  
  // Add entry to activity log
  const addLogEntry = useCallback((entry) => {
    const id = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
    setActivityLog(prev => [...prev, { ...entry, id, timestamp: new Date().toISOString() }]);
    return id;
  }, []);
  
  // Update existing log entry
  const updateLogEntry = useCallback((id, updates) => {
    setActivityLog(prev => prev.map(entry => 
      entry.id === id ? { ...entry, ...updates } : entry
    ));
  }, []);
  
  // Get scope info helpers
  const getScopeName = (scopeId) => {
    const scope = scopes.find(s => s.id === scopeId || s.scope_id === scopeId);
    return scope?.name || scope?.scope_name || 'Unknown';
  };
  
  const getScopeColor = (scopeId) => {
    const scope = scopes.find(s => s.id === scopeId || s.scope_id === scopeId);
    if (!scope) return '#6b7280';
    const sphere = spheres.find(sp => sp.sphere_id === scope.sphere_id);
    return sphere?.color || scope?.color || '#6b7280';
  };
  
  const handleGoArgus = async () => {
    if (!fullContext) return;
    
    console.log('🚀 GO ARGUS!');
    
    setIsOptimizing(true);
    setHasStartedRun(true);
    setAiError(null);
    setAiResponse(null);
    setSavedRunId(null);
    setActivityLog([]);
    
    try {
      // Step 1: Assembling context
      const assembleId = addLogEntry({
        type: 'milestone',
        label: 'Assembling context',
        detail: `${contextStats?.taskCount || 0} tasks from ${contextStats?.scopeCount || 0} scopes`,
        status: 'running',
      });
      await new Promise(r => setTimeout(r, 400));
      updateLogEntry(assembleId, { status: 'complete' });
      
      // Step 2: Creating run record
      const createRunId = addLogEntry({
        type: 'milestone',
        label: 'Creating run record',
        icon: 'bi-database',
        status: 'running',
      });
      
      const runResult = await argusApi.createRun(fullContext);
      setSavedRunId(runResult.run_id);
      updateLogEntry(createRunId, { 
        status: 'complete',
        detail: `Run #${runResult.run_id.slice(0, 8)}`,
      });
      
      // Step 3: Calling AI
      const aiCallId = addLogEntry({
        type: 'milestone',
        label: 'Connecting to Claude',
        icon: 'bi-cloud-arrow-up',
        status: 'running',
      });
      
      await new Promise((resolve, reject) => {
        argusApi.streamOptimization(
          runResult.run_id,
          fullContext,
          {
            onThinking: (data) => {
              updateLogEntry(aiCallId, { status: 'complete' });
              
              // Add thinking step - subtle style
              addLogEntry({
                type: 'thought',
                label: data.content,
                status: 'complete',
              });
            },
            onComplete: (data) => {
              // Add completion entries
              addLogEntry({
                type: 'milestone',
                label: 'Saving decisions',
                icon: 'bi-database-check',
                detail: `${data.decisions?.length || 0} decisions`,
                status: 'complete',
              });
              
              addLogEntry({
                type: 'success',
                label: 'Optimization complete!',
                status: 'complete',
              });
              
              setAiResponse(data);
              clearSession();
              setIsOptimizing(false);
              resolve(data);
            },
            onError: (data) => {
              addLogEntry({
                type: 'error',
                label: 'Error',
                detail: data.message,
                status: 'error',
              });
              reject(new Error(data.message));
            },
          }
        );
      });
      
    } catch (err) {
      console.error('❌ AI Error:', err);
      setAiError(err.message || 'Failed to get AI response');
      addLogEntry({
        type: 'error',
        label: 'Optimization failed',
        detail: err.message,
        status: 'error',
      });
      setIsOptimizing(false);
    }
  };
  
  // Handle decision accept/reject
  const handleDecisionAction = async (decisionId, action) => {
    try {
      await argusApi.actionDecision(decisionId, action);
      setAiResponse(prev => ({
        ...prev,
        decisions: prev.decisions.map(d => 
          d.decision_id === decisionId ? { ...d, user_action: action } : d
        ),
      }));
    } catch (err) {
      console.error('Failed to action decision:', err);
    }
  };
  
  // Navigate to Decisions page
  const goToDecisions = () => {
    onHide();
    navigate('/decisions');
  };
  
  // Get log icon
  const getLogIcon = (entry) => {
    if (entry.status === 'running') return <div className="cot-spinner" />;
    if (entry.status === 'error') return <i className="bi bi-x-circle-fill" />;
    
    if (entry.icon) return <i className={`bi ${entry.icon}`} />;
    
    switch (entry.type) {
      case 'milestone': return <i className="bi bi-check-circle-fill" />;
      case 'thought': return <i className="bi bi-chat-left-text" />;
      case 'success': return <i className="bi bi-check-circle-fill" />;
      default: return <i className="bi bi-dot" />;
    }
  };
  
  // Get action style for different decision types
  const getActionStyle = (action) => {
    switch (action) {
      // Task actions
      case 'create': return { bg: '#dcfce7', color: '#166534', icon: 'bi-plus-circle', label: 'Create' };
      case 'optimize': return { bg: '#dbeafe', color: '#1e40af', icon: 'bi-sliders', label: 'Optimize' };
      case 'update': return { bg: '#dbeafe', color: '#1e40af', icon: 'bi-pencil', label: 'Update' };
      case 'archive': return { bg: '#f3e8ff', color: '#7c3aed', icon: 'bi-archive', label: 'Archive' };
      case 'delete': return { bg: '#fee2e2', color: '#991b1b', icon: 'bi-trash', label: 'Delete' };
      
      // Event actions
      case 'create_event': return { bg: '#fef3c7', color: '#92400e', icon: 'bi-calendar-plus', label: 'Schedule' };
      case 'reschedule': return { bg: '#fef3c7', color: '#92400e', icon: 'bi-calendar-event', label: 'Reschedule' };
      
      // Message actions
      case 'draft_response': return { bg: '#e0f2fe', color: '#0369a1', icon: 'bi-reply', label: 'Draft Reply' };
      case 'extract_tasks': return { bg: '#f0fdf4', color: '#15803d', icon: 'bi-list-task', label: 'Extract Tasks' };
      case 'flag_message': return { bg: '#fef9c3', color: '#a16207', icon: 'bi-flag', label: 'Flag' };
      
      default: return { bg: '#f3f4f6', color: '#374151', icon: 'bi-arrow-right-circle', label: action };
    }
  };

  // Count pending decisions
  const pendingCount = aiResponse?.decisions?.filter(d => !d.user_action || d.user_action === 'pending').length || 0;
  const totalDecisions = aiResponse?.decisions?.length || 0;

  // Section renderer helper
  const renderSection = (key, icon, title, count, children) => (
    <div className={`context-section ${expandedSections[key] ? 'expanded' : ''}`}>
      <button className="context-section-header" onClick={() => toggleSection(key)}>
        <div className="section-header-left">
          <i className={`bi ${icon}`} />
          <span className="section-title">{title}</span>
          {count > 0 && <span className="section-count">{count}</span>}
        </div>
        <i className={`bi bi-chevron-${expandedSections[key] ? 'up' : 'down'}`} />
      </button>
      {expandedSections[key] && (
        <div className="context-section-content">
          {children}
        </div>
      )}
    </div>
  );

  return (
    <>
    <Modal 
      show={show} 
      onHide={onHide} 
      size="xl"
      centered
      className={`argus-fullscreen-modal ${hasStartedRun ? 'running-mode' : ''}`}
      dialogClassName="argus-modal-dialog"
    >
      <Modal.Header>
        <Modal.Title>Argus AI</Modal.Title>
        <button type="button" className="btn-close" aria-label="Close" onClick={onHide} />
      </Modal.Header>
      
      <Modal.Body className="argus-modal-body">
        {/* Pre-run view: Context preview with expandable sections */}
        {!hasStartedRun && (
          <div className="argus-prerun-view">
            <div className="prerun-hero">
              <ArgusIcon size={56} variant="active" />
              <h4>Assembling</h4>
              <p className="prerun-run-info">
                {savedRunId ? `Run #${savedRunId.slice(0, 8)}` : 'Ready to optimize'}
              </p>
            </div>
            
            {/* Context Sections */}
            <div className="context-sections">
              {/* Tracked Changes */}
              {renderSection('changes', 'bi-pencil-square', 'Tracked Changes', sessionSummary.changeCount,
                session.changeLog.length > 0 ? (
                  <div className="changes-list">
                    {session.changeLog.slice(0, 10).map((change, idx) => (
                      <div key={idx} className="change-item-preview">
                        <span className={`change-action action-${change.action}`}>{change.action}</span>
                        <span className="change-entity">{change.entityType}</span>
                        <span className="change-title">{change.after?.title || change.before?.title || 'Untitled'}</span>
                      </div>
                    ))}
                    {session.changeLog.length > 10 && (
                      <div className="more-indicator">+{session.changeLog.length - 10} more changes</div>
                    )}
                  </div>
                ) : (
                  <div className="empty-section">No changes tracked yet</div>
                )
              )}
              
              {/* Scopes */}
              {renderSection('scopes', 'bi-folder', 'Scopes', touchedScopes.length,
                touchedScopes.length > 0 ? (
                  <div className="scopes-list">
                    {touchedScopes.map(scope => (
                      <div key={scope.id} className="scope-item-preview">
                        <span className="scope-dot" style={{ background: scope.color }} />
                        <span className="scope-name">{scope.name}</span>
                        <span className="scope-sphere">{scope.sphereName}</span>
                      </div>
                    ))}
                  </div>
                ) : (
                  <div className="empty-section">No scopes selected</div>
                )
              )}
              
              {/* Tasks */}
              {renderSection('tasks', 'bi-check2-square', 'Tasks', scopeTasks.length,
                scopeTasks.length > 0 ? (
                  <div className="tasks-list">
                    {scopeTasks.slice(0, 8).map(task => (
                      <div key={task.id} className="task-item-preview">
                        <span className={`status-dot status-${task.status}`} />
                        <span className="task-title">{task.title}</span>
                        <span className="task-scope">{getScopeName(task.scopeId)}</span>
                      </div>
                    ))}
                    {scopeTasks.length > 8 && (
                      <div className="more-indicator">+{scopeTasks.length - 8} more tasks</div>
                    )}
                  </div>
                ) : (
                  <div className="empty-section">No tasks in selected scopes</div>
                )
              )}
              
              {/* Events */}
              {renderSection('events', 'bi-calendar-event', 'Events', scopeEvents.length,
                scopeEvents.length > 0 ? (
                  <div className="events-list">
                    {scopeEvents.slice(0, 5).map(event => (
                      <div key={event.id} className="event-item-preview">
                        <i className="bi bi-calendar-event" />
                        <span className="event-title">{event.title}</span>
                        <span className="event-date">
                          {event.startTime ? new Date(event.startTime).toLocaleDateString() : ''}
                        </span>
                      </div>
                    ))}
                    {scopeEvents.length > 5 && (
                      <div className="more-indicator">+{scopeEvents.length - 5} more events</div>
                    )}
                  </div>
                ) : (
                  <div className="empty-section">No events in selected scopes</div>
                )
              )}
              
              {/* Context (General + Scope-specific) */}
              {renderSection('context', 'bi-file-text', 'Additional Context', 
                (fullContext?.system_context ? 1 : 0) + (fullContext?.scopes?.filter(s => s.context)?.length || 0),
                <div className="context-preview-list">
                  {fullContext?.system_context && (
                    <div className="context-item">
                      <div className="context-item-header">
                        <i className="bi bi-globe" />
                        <span>General Context</span>
                      </div>
                      <pre className="context-text">{fullContext.system_context.substring(0, 300)}...</pre>
                    </div>
                  )}
                  {fullContext?.scopes?.filter(s => s.context).slice(0, 3).map((scope, idx) => (
                    <div key={idx} className="context-item">
                      <div className="context-item-header">
                        <span className="scope-dot" style={{ background: getScopeColor(scope.scope_id) }} />
                        <span>{scope.scope_name}</span>
                      </div>
                      <pre className="context-text">{scope.context?.substring(0, 200)}...</pre>
                    </div>
                  ))}
                </div>
              )}
              
              {/* Raw JSON Tokens */}
              {renderSection('tokens', 'bi-code-slash', 'Raw JSON', contextStats?.estimatedTokens || 0,
                <div className="json-preview">
                  <div className="json-stats">
                    <span><i className="bi bi-file-binary" /> {(contextStats?.jsonSize / 1024).toFixed(1)} KB</span>
                    <span><i className="bi bi-cpu" /> ~{contextStats?.estimatedTokens?.toLocaleString()} tokens</span>
                    <button 
                      className="btn btn-sm btn-outline-primary ms-auto"
                      onClick={() => setShowFullJson(true)}
                    >
                      <i className="bi bi-arrows-fullscreen me-1" />
                      View Full JSON
                    </button>
                  </div>
                  <pre className="json-content">{contextStats?.jsonStr?.substring(0, 2000)}...</pre>
                </div>
              )}
            </div>
            
            <div className="prerun-info">
              <i className="bi bi-info-circle" />
              <span>Past runs are available in <button className="link-btn" onClick={goToDecisions}>Decisions</button></span>
            </div>
          </div>
        )}
        
        {/* Running/Complete view: Split layout */}
        {hasStartedRun && (
          <div className="argus-split-view">
            {/* Main Content: Decisions */}
            <div className="argus-main-content">
              {isOptimizing && !aiResponse ? (
                <div className="argus-working-state">
                  <ArgusIcon size={56} variant="running" />
                  <h4>Assembling</h4>
                  <p className="run-id-label">{savedRunId ? `Run #${savedRunId.slice(0, 8)}` : 'Initializing...'}</p>
                  <p className="working-subtitle">Analyzing tasks and generating optimizations...</p>
                </div>
              ) : aiError ? (
                <div className="argus-error-state">
                  <i className="bi bi-exclamation-triangle" />
                  <h5>Optimization Failed</h5>
                  <p>{aiError}</p>
                  <button className="btn btn-outline-primary btn-sm" onClick={handleGoArgus}>
                    Try Again
                  </button>
                </div>
              ) : aiResponse ? (
                <div className="argus-decisions-view">
                  <div className="decisions-header">
                    <div className="decisions-summary">
                      <h5>
                        <i className="bi bi-check2-all" />
                        {totalDecisions} Decision{totalDecisions !== 1 ? 's' : ''}
                        {savedRunId && <span className="run-ref">Run #{savedRunId.slice(0, 8)}</span>}
                      </h5>
                    </div>
                    <div className="decisions-header-actions">
                      {pendingCount > 0 && (
                        <div className="pending-badge">
                          {pendingCount} pending
                        </div>
                      )}
                      <button className="view-in-decisions-btn" onClick={goToDecisions}>
                        <i className="bi bi-box-arrow-up-right" />
                        View in Decisions
                      </button>
                    </div>
                  </div>
                  
                  <div className="decisions-grid">
                    {aiResponse.decisions?.map((decision) => {
                      const actionStyle = getActionStyle(decision.action);
                      const entity = decision.proposed_entity || decision.entity || {};
                      const scopeColor = getScopeColor(decision.scope_id);
                      const isPending = !decision.user_action || decision.user_action === 'pending';
                      const isAccepted = decision.user_action === 'accepted';
                      const isRejected = decision.user_action === 'rejected';
                      
                      return (
                        <div 
                          key={decision.decision_id}
                          className={`decision-task-card ${!isPending ? 'resolved' : ''} ${isRejected ? 'rejected' : ''}`}
                          style={{ '--scope-color': scopeColor }}
                        >
                          <div className="card-header">
                            <span 
                              className="action-badge"
                              style={{ background: actionStyle.bg, color: actionStyle.color }}
                            >
                              <i className={`bi ${actionStyle.icon}`} />
                              {decision.action}
                            </span>
                            <span className="entity-type">{decision.entity_type}</span>
                            <span className="certainty">{Math.round(decision.certainty * 100)}%</span>
                          </div>
                          
                          <div className="card-title">
                            {entity.title || entity.subject || `New ${decision.entity_type}`}
                          </div>
                          
                          <div className="card-reasoning">
                            {decision.reasoning_summary}
                          </div>
                          
                          {/* Special display for draft responses */}
                          {decision.action === 'draft_response' && (() => {
                            // Try multiple locations for the draft body
                            const draftBody = entity.body 
                              || entity.draft_body 
                              || entity.draft?.body
                              || decision.proposed_entity?.body
                              || decision.entity?.body
                              || '';
                            const draftTone = entity.tone || entity.draft?.tone || '';
                            
                            // Debug: log what we received
                            console.log('[Draft Response] entity:', entity);
                            console.log('[Draft Response] decision:', decision);
                            console.log('[Draft Response] found body:', draftBody ? 'yes' : 'no');
                            
                            return (
                              <div className="draft-preview">
                                <div className="draft-label">
                                  <i className="bi bi-envelope me-1" />
                                  Draft Reply{draftTone ? ` (${draftTone})` : ''}:
                                </div>
                                {draftBody ? (
                                  <div className="draft-body">
                                    {draftBody.length > 250 ? draftBody.substring(0, 250) + '...' : draftBody}
                                  </div>
                                ) : (
                                  <div className="draft-body text-muted">
                                    <em>Draft body not found. Check console for entity structure.</em>
                                  </div>
                                )}
                              </div>
                            );
                          })()}
                          
                          {/* Special display for extracted tasks */}
                          {decision.action === 'extract_tasks' && entity.action_items_extracted?.length > 0 && (
                            <div className="extracted-tasks">
                              <div className="extracted-label">
                                <i className="bi bi-list-task me-1" />
                                Tasks to create:
                              </div>
                              <ul className="extracted-list">
                                {entity.action_items_extracted.slice(0, 3).map((item, idx) => (
                                  <li key={idx}>{typeof item === 'string' ? item : item.title}</li>
                                ))}
                                {entity.action_items_extracted.length > 3 && (
                                  <li className="more-items">+{entity.action_items_extracted.length - 3} more</li>
                                )}
                              </ul>
                            </div>
                          )}
                          
                          {/* Standard changes display */}
                          {decision.changes?.length > 0 && decision.action !== 'draft_response' && decision.action !== 'extract_tasks' && (
                            <div className="card-changes">
                              {decision.changes.slice(0, 3).map((change, idx) => (
                                <div key={idx} className="change-item">
                                  <span className="change-field">{change.field}:</span>
                                  <span className="change-value">{change.to ?? '(set)'}</span>
                                </div>
                              ))}
                              {decision.changes.length > 3 && (
                                <div className="change-more">+{decision.changes.length - 3} more</div>
                              )}
                            </div>
                          )}
                          
                          <div className="card-footer">
                            {isPending ? (
                              <div className="card-actions">
                                <button 
                                  className="action-btn accept"
                                  onClick={() => handleDecisionAction(decision.decision_id, 'accepted')}
                                >
                                  <i className="bi bi-check-lg" />
                                  Accept
                                </button>
                                <button 
                                  className="action-btn reject"
                                  onClick={() => handleDecisionAction(decision.decision_id, 'rejected')}
                                >
                                  <i className="bi bi-x-lg" />
                                  Reject
                                </button>
                              </div>
                            ) : (
                              <div className={`card-status ${decision.user_action}`}>
                                <i className={`bi ${isAccepted ? 'bi-check-circle-fill' : 'bi-x-circle'}`} />
                                {isAccepted ? 'Accepted' : 'Rejected'}
                              </div>
                            )}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                  
                  <div className="decisions-footer-note">
                    <i className="bi bi-info-circle" />
                    <span>
                      You can review and manage all decisions later in the{' '}
                      <button className="link-btn" onClick={goToDecisions}>Decisions</button> page.
                    </span>
                  </div>
                </div>
              ) : null}
            </div>
            
            {/* Side Panel: Chain of Thought */}
            <div className="argus-cot-panel">
              <div className="cot-header">
                <i className="bi bi-lightbulb" />
                <span>Chain of Thought</span>
              </div>
              
              <div className="cot-entries">
                {activityLog.map((entry) => (
                  <div 
                    key={entry.id} 
                    className={`cot-entry cot-${entry.type} cot-status-${entry.status}`}
                  >
                    <div className="cot-icon">
                      {getLogIcon(entry)}
                    </div>
                    <div className="cot-content">
                      <div className="cot-label">{entry.label}</div>
                      {entry.detail && <div className="cot-detail">{entry.detail}</div>}
                    </div>
                  </div>
                ))}
                <div ref={logEndRef} />
              </div>
            </div>
          </div>
        )}
      </Modal.Body>
      
      <Modal.Footer className="argus-modal-footer">
        <button className="btn btn-outline-secondary" onClick={onHide}>
          {aiResponse ? 'Close' : 'Cancel'}
        </button>
        
        {aiResponse && (
          <button className="btn btn-outline-primary" onClick={goToDecisions}>
            <i className="bi bi-list-check me-1" />
            View All Decisions
          </button>
        )}
        
        {!aiResponse && (
          <button 
            className="btn btn-primary argus-go-btn"
            onClick={handleGoArgus}
            disabled={isOptimizing || (sessionSummary.changeCount === 0 && optimizationQueueCount === 0)}
          >
            {isOptimizing ? (
              <>
                <i className="bi bi-arrow-repeat spin" />
                Running...
              </>
            ) : (
              <>
                <ArgusIcon size={18} variant="running" />
                Go Argus
              </>
            )}
          </button>
        )}
      </Modal.Footer>
    </Modal>
    
    {/* Full JSON Viewer Modal */}
    <Modal 
      show={showFullJson} 
      onHide={() => setShowFullJson(false)}
      size="xl"
      dialogClassName="full-json-modal"
    >
      <Modal.Header closeButton>
        <Modal.Title>
          <i className="bi bi-code-slash me-2" />
          Full Context JSON
          <span className="text-muted ms-2" style={{ fontSize: '0.8rem' }}>
            ({(contextStats?.jsonSize / 1024).toFixed(1)} KB, ~{contextStats?.estimatedTokens?.toLocaleString()} tokens)
          </span>
        </Modal.Title>
      </Modal.Header>
      <Modal.Body style={{ maxHeight: '70vh', overflow: 'auto', padding: 0 }}>
        <pre style={{ 
          margin: 0, 
          padding: '16px', 
          fontSize: '12px', 
          lineHeight: 1.4,
          backgroundColor: '#1e1e1e',
          color: '#d4d4d4',
          whiteSpace: 'pre-wrap',
          wordBreak: 'break-word',
        }}>
          {contextStats?.jsonStr}
        </pre>
      </Modal.Body>
      <Modal.Footer>
        <button 
          className="btn btn-outline-secondary"
          onClick={() => {
            navigator.clipboard.writeText(contextStats?.jsonStr || '');
            alert('Copied to clipboard!');
          }}
        >
          <i className="bi bi-clipboard me-1" />
          Copy to Clipboard
        </button>
        <button 
          className="btn btn-secondary"
          onClick={() => setShowFullJson(false)}
        >
          Close
        </button>
      </Modal.Footer>
    </Modal>
    </>
  );
};

export default ArgusSessionModal;
