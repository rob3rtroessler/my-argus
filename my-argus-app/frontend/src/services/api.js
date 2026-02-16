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


export default api;
