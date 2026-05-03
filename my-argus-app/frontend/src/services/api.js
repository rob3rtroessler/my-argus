import axios from 'axios';

// Create axios instance with default config
const api = axios.create({
  baseURL: '/api',
  timeout: 30000,  // 30s timeout
  headers: {
    'Content-Type': 'application/json',
  },
});

// Add response interceptor for error handling
api.interceptors.response.use(
  (response) => {
    // Return just the data object, not the full axios response
    return response.data;
  },
  (error) => {
    // Standardize error format
    const message = error.response?.data?.detail || error.message || 'An unknown error occurred';
    console.error('[API Error]', message);
    return Promise.reject({ ...error, message });
  }
);

// ===================
// TASKS API
// ===================

export const tasksApi = {
  /**
   * Get all tasks with optional filters
   */
  getAll: async (filters = {}) => {
    const params = new URLSearchParams();
    if (filters.status) params.append('status', filters.status);
    if (filters.sphere_id) params.append('sphere_id', filters.sphere_id);
    if (filters.scope_id) params.append('scope_id', filters.scope_id);
    if (filters.priority) params.append('priority', filters.priority);
    if (filters.due_before) params.append('due_before', filters.due_before);
    if (filters.due_after) params.append('due_after', filters.due_after);
    if (filters.include_completed !== undefined) params.append('include_completed', filters.include_completed);
    if (filters.limit) params.append('limit', filters.limit);
    
    const queryString = params.toString();
    return api.get(`/tasks${queryString ? '?' + queryString : ''}`);
  },

  /**
   * Get a single task by ID
   */
  getById: async (taskId) => {
    return api.get(`/tasks/${taskId}`);
  },

  /**
   * Create a new task
   */
  create: async (task) => {
    return api.post('/tasks', task);
  },

  /**
   * Update an existing task
   */
  update: async (taskId, updates) => {
    return api.put(`/tasks/${taskId}`, updates);
  },

  /**
   * Mark a task as completed
   */
  complete: async (taskId) => {
    return api.post(`/tasks/${taskId}/complete`);
  },

  /**
   * Delete a task
   */
  delete: async (taskId) => {
    return api.delete(`/tasks/${taskId}`);
  },
};


// ===================
// SPHERES API
// ===================

export const spheresApi = {
  /**
   * Get all spheres for the current user
   */
  getAll: async () => {
    return api.get('/spheres');
  },

  /**
   * Get a single sphere by ID
   */
  getById: async (sphereId) => {
    return api.get(`/spheres/${sphereId}`);
  },

  /**
   * Get all scopes under a sphere
   */
  getScopes: async (sphereId) => {
    return api.get(`/spheres/${sphereId}/scopes`);
  },

  /**
   * Create a new sphere
   */
  create: async (sphere) => {
    return api.post('/spheres', sphere);
  },

  /**
   * Update a sphere
   */
  update: async (sphereId, updates) => {
    return api.patch(`/spheres/${sphereId}`, updates);
  },

  /**
   * Delete a sphere (archive by default)
   */
  delete: async (sphereId, hardDelete = false) => {
    return api.delete(`/spheres/${sphereId}`, { params: { hard_delete: hardDelete } });
  },
};


// ===================
// COUNTS API
// ===================

export const countsApi = {
  /**
   * Get entity counts (emails, tasks) grouped by scope and sphere.
   * Returns: { byScope, bySphere, unclassified, total }
   */
  getAll: async () => {
    return api.get('/counts');
  },
};


// ===================
// SCOPES API
// ===================

export const scopesApi = {
  /**
   * Get all scopes for the current user
   */
  getAll: async (filters = {}) => {
    const params = new URLSearchParams();
    if (filters.sphere_id) params.append('sphere_id', filters.sphere_id);
    
    const queryString = params.toString();
    return api.get(`/scopes${queryString ? '?' + queryString : ''}`);
  },

  /**
   * Get a single scope by ID
   */
  getById: async (scopeId) => {
    return api.get(`/scopes/${scopeId}`);
  },

  /**
   * Create a new scope
   */
  create: async (scope) => {
    return api.post('/scopes', scope);
  },

  /**
   * Update a scope
   */
  update: async (scopeId, updates) => {
    return api.patch(`/scopes/${scopeId}`, updates);
  },

  /**
   * Delete a scope (archive by default)
   */
  delete: async (scopeId, hardDelete = false) => {
    return api.delete(`/scopes/${scopeId}`, { params: { hard_delete: hardDelete } });
  },

  /**
   * Get task stats for all scopes
   */
  getStats: async () => {
    return api.get('/scopes/stats');
  },
};


// ===================
// STATS API (combined)
// ===================

export const statsApi = {
  /**
   * Get scope stats (task counts by scope)
   */
  getScopeStats: async () => {
    return api.get('/scopes/stats');
  },

  /**
   * Get sphere stats (task counts by sphere)
   */
  getSphereStats: async () => {
    return api.get('/spheres/stats');
  },
};


// ===================
// ARGUS AI API
// ===================

// ===================
// EVENTS API
// ===================

export const eventsApi = {
  /**
   * Get all events with optional filters
   */
  getAll: async (filters = {}) => {
    const params = new URLSearchParams();
    if (filters.status) params.append('status', filters.status);
    if (filters.sphere_id) params.append('sphere_id', filters.sphere_id);
    if (filters.scope_id) params.append('scope_id', filters.scope_id);
    if (filters.event_type) params.append('event_type', filters.event_type);
    if (filters.start_after) params.append('start_after', filters.start_after);
    if (filters.start_before) params.append('start_before', filters.start_before);
    if (filters.include_cancelled !== undefined) params.append('include_cancelled', filters.include_cancelled);
    if (filters.limit) params.append('limit', filters.limit);
    
    const queryString = params.toString();
    return api.get(`/events${queryString ? '?' + queryString : ''}`);
  },

  /**
   * Get a single event by ID
   */
  getById: async (eventId) => {
    return api.get(`/events/${eventId}`);
  },

  /**
   * Create a new event
   */
  create: async (event) => {
    return api.post('/events', event);
  },

  /**
   * Update an existing event
   */
  update: async (eventId, updates) => {
    return api.put(`/events/${eventId}`, updates);
  },

  /**
   * Delete an event
   */
  delete: async (eventId) => {
    return api.delete(`/events/${eventId}`);
  },
};


// ===================
// ARGUS AI API
// ===================

export const argusApi = {
  /**
   * Step 1: Create a run and save to database
   * @param {Object} context - The full context assembled by the frontend
   * @returns {Promise<Object>} { run_id, status, message }
   */
  createRun: async (context) => {
    return api.post('/argus/runs', context);
  },

  /**
   * Step 2: Execute AI optimization for a run (non-streaming)
   * @param {string} runId - The run ID from step 1
   * @param {Object} context - The full context for AI
   * @returns {Promise<Object>} AI decisions and summary
   * 
   * Note: Uses 120s timeout since AI calls can take a while with large contexts
   */
  executeOptimization: async (runId, context) => {
    return api.post(`/argus/runs/${runId}/execute`, { context }, {
      timeout: 120000,  // 2 minutes for AI calls
    });
  },

  /**
   * Step 2 (streaming): Execute AI optimization with real-time thinking via SSE
   * @param {string} runId - The run ID from step 1
   * @param {Object} context - The full context for AI
   * @param {Object} callbacks - Event handlers
   * @param {Function} callbacks.onThinking - Called with each thinking chunk { content: "..." }
   * @param {Function} callbacks.onComplete - Called when complete with full result
   * @param {Function} callbacks.onError - Called on error with { message: "..." }
   * @returns {Function} Cleanup function to abort the stream
   */
  streamOptimization: (runId, context, { onThinking, onComplete, onError }) => {
    const controller = new AbortController();
    
    const runStream = async () => {
      try {
        const response = await fetch(`/api/argus/runs/${runId}/stream`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({ context }),
          signal: controller.signal,
        });

        if (!response.ok) {
          const errData = await response.json().catch(() => ({}));
          throw new Error(errData.detail || `HTTP ${response.status}`);
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (true) {
          const { done, value } = await reader.read();
          if (done) break;

          buffer += decoder.decode(value, { stream: true });

          // Process complete SSE events
          const lines = buffer.split('\n');
          buffer = lines.pop() || '';  // Keep incomplete line in buffer

          let eventType = null;
          let eventData = '';

          for (const line of lines) {
            if (line.startsWith('event: ')) {
              eventType = line.slice(7).trim();
            } else if (line.startsWith('data: ')) {
              eventData = line.slice(6);
            } else if (line === '' && eventType && eventData) {
              // Empty line signals end of event
              try {
                const data = JSON.parse(eventData);
                
                if (eventType === 'thinking' && onThinking) {
                  onThinking(data);
                } else if (eventType === 'complete' && onComplete) {
                  onComplete(data);
                } else if (eventType === 'error' && onError) {
                  onError(data);
                }
              } catch (e) {
                console.error('[SSE] Failed to parse event data:', eventData, e);
              }
              
              eventType = null;
              eventData = '';
            }
          }
        }
      } catch (err) {
        if (err.name !== 'AbortError') {
          console.error('[SSE] Stream error:', err);
          if (onError) onError({ message: err.message });
        }
      }
    };

    runStream();

    // Return cleanup function
    return () => controller.abort();
  },

  /**
   * Step 3: Accept/reject/modify a decision
   * @param {string} decisionId - The decision ID
   * @param {string} action - 'accepted', 'rejected', or 'modified'
   * @param {Object} modifiedEntity - Optional modified entity if action is 'modified'
   * @param {string} feedback - Optional user feedback
   */
  actionDecision: async (decisionId, action, modifiedEntity = null, feedback = null) => {
    return api.post(`/argus/decisions/${decisionId}/action`, {
      action,
      modified_entity: modifiedEntity,
      feedback,
    });
  },

  /**
   * Get all runs for the current user
   * @param {number} limit - Max number of runs to fetch (default 50)
   * @returns {Promise<Object>} { runs: [...] }
   */
  getRuns: async (limit = 50) => {
    return api.get(`/argus/runs?limit=${limit}`);
  },

  /**
   * Get all decisions for the current user (pending, accepted, rejected)
   * @param {number} limit - Max number of decisions to fetch (default 100)
   * @returns {Promise<Object>} { decisions: [...], count: number }
   */
  getDecisions: async (limit = 100) => {
    return api.get(`/argus/decisions?limit=${limit}`);
  },

  /**
   * Get all pending decisions for the current user
   * @returns {Promise<Object>} { decisions: [...], count: number }
   */
  getPendingDecisions: async () => {
    return api.get('/argus/decisions/pending');
  },

  /**
   * Get run details including decisions
   * @param {string} runId - The run ID
   */
  getRun: async (runId) => {
    return api.get(`/argus/runs/${runId}`);
  },

  /**
   * Check if Argus is configured and ready
   */
  health: async () => {
    return api.get('/argus/health');
  },
};


export default api;
