/**
 * SessionContext - Argus Session Management
 * 
 * Tracks all user changes during a session for AI optimization.
 * 
 * Features:
 * - Tracks creates, updates, deletes for tasks/events/messages
 * - Maintains optimization queue (items flagged for AI)
 * - Persists to localStorage (survives refresh)
 * - Provides context assembly for AI API call
 */

import React, { createContext, useContext, useState, useEffect, useCallback, useMemo } from 'react';

// Simple UUID generator (no external dependency needed)
const generateUUID = () => {
  if (typeof crypto !== 'undefined' && crypto.randomUUID) {
    return crypto.randomUUID();
  }
  // Fallback for older browsers
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, (c) => {
    const r = Math.random() * 16 | 0;
    const v = c === 'x' ? r : (r & 0x3 | 0x8);
    return v.toString(16);
  });
};

// Storage key for localStorage
const STORAGE_KEY = 'argus_session';

// Session status values
const SESSION_STATUS = {
  ACTIVE: 'active',
  SUBMITTING: 'submitting',
  REVIEWING: 'reviewing',
  COMMITTED: 'committed',
};

// Initial session state
const createNewSession = () => ({
  sessionId: generateUUID(),
  startedAt: new Date().toISOString(),
  lastActivityAt: new Date().toISOString(),
  status: SESSION_STATUS.ACTIVE,
  
  // All changes tracked as a log
  changeLog: [],
  
  // Items flagged for AI optimization (by entity type and ID)
  optimizationQueue: {
    tasks: new Set(),
    events: new Set(),
    messages: new Set(),
  },
  
  // Scopes that have been touched (for context assembly)
  touchedScopeIds: new Set(),
  
  // Stats
  stats: {
    creates: 0,
    updates: 0,
    deletes: 0,
    flaggedForOptimization: 0,
  },
});

// Convert session to JSON-serializable format (Sets → Arrays)
const serializeSession = (session) => ({
  ...session,
  optimizationQueue: {
    tasks: Array.from(session.optimizationQueue.tasks),
    events: Array.from(session.optimizationQueue.events),
    messages: Array.from(session.optimizationQueue.messages),
  },
  touchedScopeIds: Array.from(session.touchedScopeIds),
});

// Convert JSON back to session format (Arrays → Sets)
const deserializeSession = (data) => ({
  ...data,
  optimizationQueue: {
    tasks: new Set(data.optimizationQueue?.tasks || []),
    events: new Set(data.optimizationQueue?.events || []),
    messages: new Set(data.optimizationQueue?.messages || []),
  },
  touchedScopeIds: new Set(data.touchedScopeIds || []),
});

// Load session from localStorage
const loadSession = () => {
  try {
    const stored = localStorage.getItem(STORAGE_KEY);
    if (stored) {
      const parsed = JSON.parse(stored);
      // Check if session is stale (older than 24 hours)
      const startedAt = new Date(parsed.startedAt);
      const hoursSinceStart = (Date.now() - startedAt.getTime()) / (1000 * 60 * 60);
      if (hoursSinceStart > 24) {
        console.log('[Session] Clearing stale session (>24h old)');
        localStorage.removeItem(STORAGE_KEY);
        return createNewSession();
      }
      console.log('[Session] Restored session:', parsed.sessionId);
      return deserializeSession(parsed);
    }
  } catch (err) {
    console.error('[Session] Failed to load session:', err);
    localStorage.removeItem(STORAGE_KEY);
  }
  return createNewSession();
};

// Save session to localStorage
const saveSession = (session) => {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(serializeSession(session)));
  } catch (err) {
    console.error('[Session] Failed to save session:', err);
  }
};

// Context
const SessionContext = createContext(null);

/**
 * SessionProvider - Wraps the app to provide session tracking
 */
export function SessionProvider({ children }) {
  const [session, setSession] = useState(loadSession);
  
  // Persist to localStorage on every change
  useEffect(() => {
    saveSession(session);
  }, [session]);
  
  /**
   * Update last activity timestamp
   */
  const touch = useCallback(() => {
    setSession(prev => ({
      ...prev,
      lastActivityAt: new Date().toISOString(),
    }));
  }, []);
  
  /**
   * Track a change (create, update, delete)
   */
  const trackChange = useCallback(({
    entityType,  // 'task' | 'event' | 'message' | 'note'
    entityId,    // ID of the entity (can be temp ID for creates)
    action,      // 'create' | 'update' | 'delete'
    before,      // State before change (null for creates)
    after,       // State after change (null for deletes)
    scopeId,     // Scope this entity belongs to
  }) => {
    const change = {
      id: generateUUID(),
      timestamp: new Date().toISOString(),
      entityType,
      entityId,
      action,
      before,
      after,
      scopeId,
    };
    
    setSession(prev => {
      const newTouchedScopes = new Set(prev.touchedScopeIds);
      if (scopeId) {
        newTouchedScopes.add(scopeId);
      }
      
      const newStats = { ...prev.stats };
      if (action === 'create') newStats.creates++;
      else if (action === 'update') newStats.updates++;
      else if (action === 'delete') newStats.deletes++;
      
      return {
        ...prev,
        lastActivityAt: new Date().toISOString(),
        changeLog: [...prev.changeLog, change],
        touchedScopeIds: newTouchedScopes,
        stats: newStats,
      };
    });
    
    console.log('[Session] Tracked change:', action, entityType, entityId);
    return change.id;
  }, []);
  
  /**
   * Add item to optimization queue (flag for AI)
   * Also marks the scope as touched so full scope context is included
   */
  const flagForOptimization = useCallback((entityType, entityId, scopeId = null) => {
    setSession(prev => {
      const queue = prev.optimizationQueue[entityType + 's'] || prev.optimizationQueue.tasks;
      const newQueue = new Set(queue);
      newQueue.add(entityId);
      
      // Also mark the scope as touched so we get full context
      const newTouchedScopes = new Set(prev.touchedScopeIds);
      if (scopeId) {
        newTouchedScopes.add(scopeId);
      }
      
      return {
        ...prev,
        lastActivityAt: new Date().toISOString(),
        optimizationQueue: {
          ...prev.optimizationQueue,
          [entityType + 's']: newQueue,
        },
        touchedScopeIds: newTouchedScopes,
        stats: {
          ...prev.stats,
          flaggedForOptimization: prev.stats.flaggedForOptimization + 1,
        },
      };
    });
    
    console.log('[Session] Flagged for optimization:', entityType, entityId, 'scope:', scopeId);
  }, []);
  
  /**
   * Remove item from optimization queue
   */
  const unflagForOptimization = useCallback((entityType, entityId) => {
    setSession(prev => {
      const queueKey = entityType + 's';
      const queue = prev.optimizationQueue[queueKey];
      if (!queue) return prev;
      
      const newQueue = new Set(queue);
      newQueue.delete(entityId);
      
      return {
        ...prev,
        lastActivityAt: new Date().toISOString(),
        optimizationQueue: {
          ...prev.optimizationQueue,
          [queueKey]: newQueue,
        },
        stats: {
          ...prev.stats,
          flaggedForOptimization: Math.max(0, prev.stats.flaggedForOptimization - 1),
        },
      };
    });
    
    console.log('[Session] Unflagged from optimization:', entityType, entityId);
  }, []);
  
  /**
   * Toggle optimization flag for an item
   * Pass scopeId to ensure we get full scope context when flagging
   */
  const toggleOptimizationFlag = useCallback((entityType, entityId, scopeId = null) => {
    const queueKey = entityType + 's';
    const queue = session.optimizationQueue[queueKey];
    if (queue?.has(entityId)) {
      unflagForOptimization(entityType, entityId);
      return false;
    } else {
      flagForOptimization(entityType, entityId, scopeId);
      return true;
    }
  }, [session.optimizationQueue, flagForOptimization, unflagForOptimization]);
  
  /**
   * Check if an item is flagged for optimization
   */
  const isOptimizationFlagged = useCallback((entityType, entityId) => {
    const queueKey = entityType + 's';
    return session.optimizationQueue[queueKey]?.has(entityId) || false;
  }, [session.optimizationQueue]);
  
  /**
   * Get total count of items flagged for optimization
   */
  const optimizationQueueCount = useMemo(() => {
    return (
      session.optimizationQueue.tasks.size +
      session.optimizationQueue.events.size +
      session.optimizationQueue.messages.size
    );
  }, [session.optimizationQueue]);
  
  /**
   * Get total count of changes
   */
  const changeCount = useMemo(() => {
    return session.changeLog.length;
  }, [session.changeLog]);
  
  /**
   * Get session summary for display
   */
  const sessionSummary = useMemo(() => ({
    sessionId: session.sessionId,
    startedAt: session.startedAt,
    lastActivityAt: session.lastActivityAt,
    status: session.status,
    changeCount: session.changeLog.length,
    optimizationQueueCount,
    touchedScopeCount: session.touchedScopeIds.size,
    stats: session.stats,
  }), [session, optimizationQueueCount]);
  
  /**
   * Assemble MINIMAL context (just what changed) - for quick reference
   */
  const assembleContext = useCallback((scopes = [], tasks = [], events = [], messages = []) => {
    // Get items flagged for optimization
    const optimizationQueueItems = {
      tasks: tasks.filter(t => session.optimizationQueue.tasks.has(t.id)),
      events: events.filter(e => session.optimizationQueue.events.has(e.id)),
      messages: messages.filter(m => session.optimizationQueue.messages.has(m.id)),
    };
    
    // Get touched scopes with their recent items
    const touchedScopes = scopes
      .filter(s => session.touchedScopeIds.has(s.id))
      .map(scope => ({
        scope_id: scope.id,
        scope_name: scope.name,
        sphere_id: scope.sphereId,
        session_changes: session.changeLog.filter(c => c.scopeId === scope.id),
      }));
    
    return {
      session: {
        id: session.sessionId,
        current_local_time: new Date().toLocaleString('en-US', { 
          weekday: 'long', 
          year: 'numeric', 
          month: 'long', 
          day: 'numeric',
          hour: 'numeric',
          minute: '2-digit',
          hour12: true 
        }),
        current_date: new Date().toLocaleDateString('en-CA'),
        user_timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
      },
      scopes: touchedScopes,
      optimization_queue: optimizationQueueItems,
      change_log: session.changeLog,
    };
  }, [session]);
  
  /**
   * Assemble FULL context for AI API call
   * 
   * This includes ALL items in touched scopes - not just what changed.
   * The idea: when you change a task in "wedding_planning", 
   * the AI should see ALL wedding tasks/events/messages to give smart suggestions.
   * 
   * Context is 10-100x larger than just the tracked changes.
   */
  const assembleFullContext = useCallback((
    scopes = [], 
    spheres = [], 
    tasks = [], 
    events = [], 
    messages = [],
    calendarWindow = [],   // All events for next 14 days
    recentDecisions = [],  // Recent Argus decisions for learning
    linkedDocuments = [],  // Linked Google Docs/Sheets for context
    contextItems = []      // Principles, intentions, style, reasoning, references
  ) => {
    // DEBUG: Log all inputs with full scope details
    console.log('=== ASSEMBLE FULL CONTEXT DEBUG ===');
    console.log('[assembleFullContext] Input scopes (ALL):', scopes.map(s => ({ id: s.id, scopeId: s.scopeId, name: s.name })));
    console.log('[assembleFullContext] Input tasks:', tasks.length);
    if (tasks.length > 0) {
      console.log('[assembleFullContext] Sample tasks:', tasks.slice(0, 5).map(t => ({ id: t.id, scopeId: t.scopeId, title: t.title?.substring(0, 30) })));
    }
    console.log('[assembleFullContext] Input events:', events.length);
    if (events.length > 0) {
      console.log('[assembleFullContext] Sample events:', events.slice(0, 5).map(e => ({ id: e.id, scopeId: e.scopeId, title: e.title?.substring(0, 30) })));
    }
    console.log('[assembleFullContext] Input messages:', messages.length);
    if (messages.length > 0) {
      console.log('[assembleFullContext] Sample messages:', messages.slice(0, 5).map(m => ({ id: m.id, scopeId: m.scopeId, subject: m.subject?.substring(0, 30) })));
    }
    console.log('[assembleFullContext] Calendar window events:', calendarWindow.length);
    console.log('[assembleFullContext] Recent decisions:', recentDecisions.length);
    console.log('[assembleFullContext] Touched scope IDs:', Array.from(session.touchedScopeIds));
    
    // Find which scopes are touched
    const touchedScopesList = scopes.filter(s => session.touchedScopeIds.has(s.id));
    console.log('[assembleFullContext] Touched scopes found:', touchedScopesList.map(s => ({ id: s.id, name: s.name })));
    
    // Get items flagged for optimization
    const optimizationQueueItems = {
      tasks: tasks.filter(t => session.optimizationQueue.tasks.has(t.id)),
      events: events.filter(e => session.optimizationQueue.events.has(e.id)),
      messages: messages.filter(m => session.optimizationQueue.messages.has(m.id)),
    };
    
    // Get touched scopes with ALL their items (not just changed)
    const touchedScopes = scopes
      .filter(s => session.touchedScopeIds.has(s.id))
      .map(scope => {
        const sphere = spheres.find(sp => sp.id === scope.sphereId);
        
        // Get ALL items in this scope (this is the key difference!)
        const scopeTasks = tasks.filter(t => t.scopeId === scope.id);
        const scopeEvents = events.filter(e => e.scopeId === scope.id);
        const scopeMessages = messages.filter(m => m.scopeId === scope.id);
        const scopeDocs = linkedDocuments.filter(d => d.scope_id === scope.id && d.include_in_context);
        
        // Get context items for this scope (values, principles, intentions, reasoning, style)
        const scopeContextItems = contextItems.filter(c => c.scope_ids?.includes(scope.id));
        
        // DEBUG: Log per-scope filtering with sample data
        console.log(`[assembleFullContext] Scope "${scope.name}" (${scope.id}):`, {
          tasksMatched: scopeTasks.length,
          eventsMatched: scopeEvents.length,
          messagesMatched: scopeMessages.length,
        });
        
        // Show WHY tasks don't match
        if (scopeTasks.length === 0 && tasks.length > 0) {
          console.log(`[assembleFullContext] No tasks match scope.id="${scope.id}". First 5 task scopeIds:`,
            tasks.slice(0, 5).map(t => ({ id: t.id, scopeId: t.scopeId, title: t.title?.substring(0, 20) }))
          );
        }
        if (scopeMessages.length === 0 && messages.length > 0) {
          console.log(`[assembleFullContext] No messages match scope.id="${scope.id}". First 5 message scopeIds:`,
            messages.slice(0, 5).map(m => ({ id: m.id, scopeId: m.scopeId, subject: m.subject?.substring(0, 20) }))
          );
        }
        
        // Get changes specific to this scope
        const scopeChanges = session.changeLog.filter(c => c.scopeId === scope.id);
        
        // Mark which items were changed in this session
        const changedTaskIds = new Set(scopeChanges.filter(c => c.entityType === 'task').map(c => c.entityId));
        const changedEventIds = new Set(scopeChanges.filter(c => c.entityType === 'event').map(c => c.entityId));
        
        return {
          scope_id: scope.id,
          scope_name: scope.name,
          sphere_id: scope.sphereId,
          sphere_name: sphere?.name || 'Unknown',
          
          // Scope-specific context (from Context page)
          // Hierarchy: Values > Principles > Intentions > Reasoning > Style
          
          // Values specific to this scope
          values: scopeContextItems
            .filter(c => c.type === 'value')
            .map(c => ({ title: c.title, content: c.content })),
          
          // Principles specific to this scope
          principles: scopeContextItems
            .filter(c => c.type === 'principle')
            .map(c => ({ title: c.title, content: c.content })),
          
          // Intentions/goals for this scope
          intentions: scopeContextItems
            .filter(c => c.type === 'intention')
            .map(c => ({ title: c.title, content: c.content })),
          
          // Reasoning patterns for this scope
          reasoning: scopeContextItems
            .filter(c => c.type === 'reasoning')
            .map(c => ({ title: c.title, content: c.content })),
          
          // Style for this scope
          style: scopeContextItems
            .filter(c => c.type === 'style')
            .map(c => ({ title: c.title, content: c.content, examples: c.examples })),
          
          // Legacy scope definition fields (kept for backwards compatibility)
          definition: {
            description: scope.description || null,
            constraints: scope.constraints || [],
            key_relationships: scope.keyRelationships || [],
          },
          
          // ALL tasks in this scope (with change markers)
          all_tasks: scopeTasks.map(t => ({
            ...t,
            _changed_this_session: changedTaskIds.has(t.id),
            _flagged_for_optimization: session.optimizationQueue.tasks.has(t.id),
          })),
          
          // ALL events in this scope
          all_events: scopeEvents.map(e => ({
            ...e,
            _changed_this_session: changedEventIds.has(e.id),
          })),
          
          // ALL messages in this scope
          all_messages: scopeMessages,
          
          // Linked documents (Google Docs/Sheets) for reference
          // Content is pre-fetched if include_in_context=true
          linked_documents: scopeDocs.map(d => ({
            document_id: d.document_id,
            title: d.title,
            mime_type: d.mime_type,
            notes: d.notes,
            web_view_link: d.web_view_link,
            content: d.content || null,
            truncated: d.truncated || false,
          })),
          
          // The specific changes made in this session
          session_changes: scopeChanges,
          
          // Summary stats
          stats: {
            total_tasks: scopeTasks.length,
            completed_tasks: scopeTasks.filter(t => t.status === 'completed').length,
            pending_tasks: scopeTasks.filter(t => t.status === 'pending').length,
            changes_this_session: scopeChanges.length,
            linked_documents: scopeDocs.length,
          },
        };
      });
    
    return {
      // Session metadata
      session: {
        id: session.sessionId,
        // Explicit local time to avoid timezone confusion
        current_local_time: new Date().toLocaleString('en-US', { 
          weekday: 'long', 
          year: 'numeric', 
          month: 'long', 
          day: 'numeric',
          hour: 'numeric',
          minute: '2-digit',
          hour12: true 
        }),
        current_date: new Date().toLocaleDateString('en-CA'), // YYYY-MM-DD format
        current_time_24h: new Date().toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' }),
        day_of_week: new Date().toLocaleDateString('en-US', { weekday: 'long' }),
        user_timezone: Intl.DateTimeFormat().resolvedOptions().timeZone,
        utc_offset: new Date().toLocaleTimeString('en-US', { timeZoneName: 'short' }).split(' ').pop(),
        started_at: session.startedAt,
        total_changes: session.changeLog.length,
      },
      
      // User's global context (items with no scope assignment)
      // Hierarchy: Values > Principles > Intentions > Reasoning > Style
      user_context: {
        // Values - highest order: Who do I want to be?
        values: contextItems
          .filter(c => c.type === 'value' && (!c.scope_ids || c.scope_ids.length === 0))
          .map(c => ({ title: c.title, content: c.content })),
        
        // Principles - general guiding principles
        principles: contextItems
          .filter(c => c.type === 'principle' && (!c.scope_ids || c.scope_ids.length === 0))
          .map(c => ({ title: c.title, content: c.content })),
        
        // Intentions - goals, what do I want to achieve?
        intentions: contextItems
          .filter(c => c.type === 'intention' && (!c.scope_ids || c.scope_ids.length === 0))
          .map(c => ({ title: c.title, content: c.content })),
        
        // Reasoning - mental models, how do I approach problems?
        reasoning: contextItems
          .filter(c => c.type === 'reasoning' && (!c.scope_ids || c.scope_ids.length === 0))
          .map(c => ({ title: c.title, content: c.content })),
        
        // Style - communication and work style
        style: contextItems
          .filter(c => c.type === 'style' && (!c.scope_ids || c.scope_ids.length === 0))
          .map(c => ({ title: c.title, content: c.content, examples: c.examples })),
      },
      
      // Full context for each touched scope
      scopes: touchedScopes,
      
      // Calendar window: ALL events for next 14 days (for scheduling)
      calendar_window: calendarWindow.map(e => ({
        id: e.id,
        title: e.title,
        start: e.start || e.startTime,
        end: e.end || e.endTime,
        scopeId: e.scopeId,
        scopeName: e.scopeName,
        eventType: e.eventType || 'event',
        location: e.location,
      })),
      
      // Recent Argus decisions (for learning from user patterns)
      recent_decisions: recentDecisions.slice(0, 30).map(d => ({
        decision_id: d.decision_id,
        action: d.action,
        entity_type: d.entity_type,
        user_action: d.user_action, // accepted, rejected, modified
        certainty: d.certainty,
        reasoning_summary: d.reasoning_summary,
        created_at: d.created_at,
      })),
      
      // Items explicitly flagged for AI optimization
      optimization_queue: {
        task_ids: Array.from(session.optimizationQueue.tasks),
        event_ids: Array.from(session.optimizationQueue.events),
        message_ids: Array.from(session.optimizationQueue.messages),
        // Include the full items for easy access
        tasks: optimizationQueueItems.tasks,
        events: optimizationQueueItems.events,
        messages: optimizationQueueItems.messages,
      },
      
      // Raw change log (for audit/debugging)
      change_log: session.changeLog,
    };
  }, [session]);
  
  /**
   * Update session status
   */
  const setStatus = useCallback((status) => {
    setSession(prev => ({
      ...prev,
      status,
      lastActivityAt: new Date().toISOString(),
    }));
  }, []);
  
  /**
   * Clear session and start fresh
   */
  const clearSession = useCallback(() => {
    console.log('[Session] Clearing session, starting fresh');
    const newSession = createNewSession();
    setSession(newSession);
    return newSession;
  }, []);
  
  /**
   * Get the full session data (for debugging or saving to DB)
   */
  const getFullSession = useCallback(() => {
    return serializeSession(session);
  }, [session]);
  
  const value = {
    // Session data
    session,
    sessionSummary,
    
    // Counts
    changeCount,
    optimizationQueueCount,
    
    // Actions
    trackChange,
    flagForOptimization,
    unflagForOptimization,
    toggleOptimizationFlag,
    isOptimizationFlagged,
    
    // Session management
    setStatus,
    clearSession,
    touch,
    
    // Context assembly
    assembleContext,
    assembleFullContext,
    getFullSession,
    
    // Constants
    SESSION_STATUS,
  };
  
  return (
    <SessionContext.Provider value={value}>
      {children}
    </SessionContext.Provider>
  );
}

/**
 * Hook to access session context
 */
export function useSession() {
  const context = useContext(SessionContext);
  if (!context) {
    throw new Error('useSession must be used within a SessionProvider');
  }
  return context;
}

export default SessionContext;
