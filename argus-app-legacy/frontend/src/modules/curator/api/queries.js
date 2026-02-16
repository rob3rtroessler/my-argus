/**
 * React Query hooks for Curator API
 */
import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';

const API_BASE = '/api/curator';

/**
 * Fetch helper with error handling
 */
async function fetchCurator(endpoint, params = {}) {
  const searchParams = new URLSearchParams();
  
  Object.entries(params).forEach(([key, value]) => {
    if (value !== null && value !== undefined && value !== '') {
      if (typeof value === 'object' && !Array.isArray(value)) {
        // JSON stringify objects (like filters)
        searchParams.set(key, JSON.stringify(value));
      } else if (Array.isArray(value)) {
        searchParams.set(key, value.join(','));
      } else {
        searchParams.set(key, String(value));
      }
    }
  });
  
  const url = `${API_BASE}${endpoint}${searchParams.toString() ? `?${searchParams}` : ''}`;
  
  const response = await fetch(url);
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(error.detail || error.error || `HTTP ${response.status}`);
  }
  
  return response.json();
}

/**
 * POST helper
 */
async function postCurator(endpoint, body) {
  const response = await fetch(`${API_BASE}${endpoint}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(error.detail || error.error || `HTTP ${response.status}`);
  }
  
  return response.json();
}

/**
 * PUT helper
 */
async function putCurator(endpoint, body) {
  const response = await fetch(`${API_BASE}${endpoint}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(error.detail || error.error || `HTTP ${response.status}`);
  }
  
  return response.json();
}


// =============================================================================
// Columns
// =============================================================================

/**
 * Fetch available columns for hierarchy building
 */
export function useColumns() {
  return useQuery({
    queryKey: ['curator', 'columns'],
    queryFn: () => fetchCurator('/columns'),
    staleTime: Infinity, // Column metadata rarely changes
    refetchOnWindowFocus: false,
  });
}


// =============================================================================
// Distributions (for Hierarchy Builder Modal)
// =============================================================================

/**
 * Fetch column value distributions
 * 
 * @param {Object} params
 * @param {string[]} params.columns - Column names to get distributions for
 * @param {Object} params.filters - Current filter state
 * @param {string} params.date_from - Start date
 * @param {string} params.date_to - End date
 * @param {number} params.limit - Max values per column
 */
export function useDistributions({ columns, filters, date_from, date_to, limit } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'distributions', { columns, filters, date_from, date_to, limit }],
    queryFn: () => fetchCurator('/distributions', { columns, filters, date_from, date_to, limit }),
    staleTime: 5 * 60 * 1000, // 5 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}


// =============================================================================
// Hierarchy (from Gold Table - PRIMARY data source)
// =============================================================================

/**
 * Fetch pre-aggregated hierarchy data from the gold table.
 * This is the PRIMARY data source for the Sunburst and Hierarchy Builder.
 * 
 * @param {Object} params
 * @param {number} params.level - Hierarchy level (0=root children, 1=second level, etc.)
 * @param {Object} params.filters - Dimension filters (e.g., { health_system_code: ["HSA"] })
 */
export function useHierarchy({ level = 0, filters } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'hierarchy', { level, filters }],
    queryFn: () => fetchCurator('/hierarchy', { level, filters }),
    staleTime: 5 * 60 * 1000, // 5 minutes - gold table data is stable
    refetchOnWindowFocus: false,
    retry: false, // Don't retry on failure - fail hard
    ...options,
  });
}


// =============================================================================
// Aggregate (legacy fallback for Sunburst)
// =============================================================================

/**
 * Fetch hierarchical aggregated data for sunburst (legacy fallback)
 * 
 * @param {Object} params
 * @param {string[]} params.group_by - Column names in hierarchy order
 * @param {Object} params.filters - Current filter state
 * @param {string} params.date_from - Start date
 * @param {string} params.date_to - End date
 * @param {number} params.limit - Max rows
 */
export function useAggregate({ group_by, filters, date_from, date_to, limit } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'aggregate', { group_by, filters, date_from, date_to, limit }],
    queryFn: () => fetchCurator('/aggregate', { group_by, filters, date_from, date_to, limit }),
    enabled: Boolean(group_by?.length > 0),
    staleTime: 5 * 60 * 1000, // 5 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}


// =============================================================================
// Cases (for Case List)
// =============================================================================

/**
 * Fetch case-level data for case list
 * 
 * @param {Object} params
 * @param {Object} params.filters - Current filter state
 * @param {string} params.date_from - Start date
 * @param {string} params.date_to - End date
 * @param {number} params.limit - Page size
 * @param {number} params.offset - Pagination offset
 * @param {boolean} params.sample_random - Randomly sample cases
 */
export function useCases({ filters, date_from, date_to, limit, offset, sample_random } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'cases', { filters, date_from, date_to, limit, offset, sample_random }],
    queryFn: () => fetchCurator('/cases', { filters, date_from, date_to, limit, offset, sample_random }),
    staleTime: 2 * 60 * 1000, // 2 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}


// =============================================================================
// Tickets
// =============================================================================

/**
 * Fetch list of tickets
 * 
 * @param {Object} params
 * @param {string} params.status - Filter by status
 */
export function useTickets({ status } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'tickets', { status }],
    queryFn: () => fetchCurator('/tickets', { status }),
    staleTime: 1 * 60 * 1000, // 1 minute
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Fetch a single ticket by ID
 */
export function useTicket(ticketId, options = {}) {
  return useQuery({
    queryKey: ['curator', 'tickets', ticketId],
    queryFn: () => fetchCurator(`/tickets/${ticketId}`),
    enabled: Boolean(ticketId),
    staleTime: 1 * 60 * 1000, // 1 minute
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Create a new ticket (submit samples to CQA)
 */
export function useCreateTicket() {
  const queryClient = useQueryClient();
  
  return useMutation({
    mutationFn: (ticketData) => postCurator('/tickets', ticketData),
    onSuccess: () => {
      // Invalidate tickets list
      queryClient.invalidateQueries(['curator', 'tickets']);
    },
  });
}


// =============================================================================
// JIRA Integration
// =============================================================================

/**
 * Check JIRA configuration status
 */
export function useJiraStatus(options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'status'],
    queryFn: () => fetchCurator('/jira/status'),
    staleTime: 5 * 60 * 1000, // 5 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Fetch JIRA tickets from a board
 * 
 * @param {Object} params
 * @param {number} params.boardId - JIRA board ID (default: 1176 for DSRC)
 * @param {string} params.jql - Optional JQL filter
 * @param {number} params.maxResults - Max results (default: 50)
 */
export function useJiraBoardTickets({ boardId = 1176, jql = '', maxResults = 50 } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'boards', boardId, 'issues', { jql, maxResults }],
    queryFn: () => fetchCurator(`/jira/boards/${boardId}/issues`, { jql, max_results: maxResults }),
    staleTime: 2 * 60 * 1000, // 2 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Fetch a single JIRA ticket by key
 * 
 * @param {string} ticketKey - JIRA ticket key (e.g., "DSRC-123")
 * @param {Object} params
 * @param {boolean} params.full - If true, fetch ALL fields including description, custom fields
 */
export function useJiraTicket(ticketKey, { full = false } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'tickets', ticketKey, { full }],
    queryFn: () => fetchCurator(`/jira/tickets/${ticketKey}`, { full }),
    enabled: Boolean(ticketKey),
    staleTime: 2 * 60 * 1000, // 2 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Fetch all JIRA field definitions
 * Useful for understanding custom field IDs
 */
export function useJiraFields(options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'fields'],
    queryFn: () => fetchCurator('/jira/fields'),
    staleTime: 30 * 60 * 1000, // 30 minutes (field definitions rarely change)
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Search JIRA tickets with JQL
 * 
 * @param {Object} params
 * @param {string} params.jql - JQL query
 * @param {string} params.project - Project key (alternative to jql)
 * @param {number} params.maxResults - Max results
 */
export function useJiraSearch({ jql = '', project = '', maxResults = 50 } = {}, options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'search', { jql, project, maxResults }],
    queryFn: () => fetchCurator('/jira/tickets', { jql, project, max_results: maxResults }),
    enabled: Boolean(jql || project),
    staleTime: 2 * 60 * 1000, // 2 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Get JIRA board info
 */
export function useJiraBoardInfo(boardId, options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'boards', boardId],
    queryFn: () => fetchCurator(`/jira/boards/${boardId}`),
    enabled: Boolean(boardId),
    staleTime: 10 * 60 * 1000, // 10 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Get the next available JIRA ticket number for a project.
 * 
 * @param {string} project - Project key (default: "DSRC")
 */
export function useNextTicketNumber(project = 'DSRC', options = {}) {
  return useQuery({
    queryKey: ['curator', 'jira', 'next-ticket-number', project],
    queryFn: () => fetchCurator('/jira/next-ticket-number', { project }),
    staleTime: 30 * 1000, // 30 seconds - ticket numbers can change quickly
    refetchOnWindowFocus: false,
    ...options,
  });
}

/**
 * Create a new JIRA ticket with sampling conditions.
 * 
 * Usage:
 *   const createTicket = useCreateJiraTicket();
 *   createTicket.mutate({
 *     project: 'DSRC',
 *     summary: 'Ticket title',
 *     description: 'Description',
 *     sampling_conditions: { ... }
 *   });
 */
export function useCreateJiraTicket() {
  const queryClient = useQueryClient();
  
  return useMutation({
    mutationFn: (ticketData) => postCurator('/jira/tickets', ticketData),
    onSuccess: (data) => {
      // Invalidate the next ticket number query
      queryClient.invalidateQueries(['curator', 'jira', 'next-ticket-number']);
      // Invalidate the board tickets list
      queryClient.invalidateQueries(['curator', 'jira', 'boards']);
      // Invalidate any JIRA search results
      queryClient.invalidateQueries(['curator', 'jira', 'search']);
    },
  });
}

/**
 * Update an existing JIRA ticket.
 * 
 * Usage:
 *   const updateTicket = useUpdateJiraTicket();
 *   updateTicket.mutate({
 *     ticketKey: 'DSRC-7',
 *     data: {
 *       summary: 'Updated title',
 *       description: 'Updated description',
 *       sampling_conditions: { ... }
 *     }
 *   });
 */
export function useUpdateJiraTicket() {
  const queryClient = useQueryClient();
  
  return useMutation({
    mutationFn: ({ ticketKey, data }) => putCurator(`/jira/tickets/${ticketKey}`, data),
    onSuccess: (data, variables) => {
      // Invalidate the specific ticket query
      queryClient.invalidateQueries(['curator', 'jira', 'tickets', variables.ticketKey]);
      // Invalidate the board tickets list
      queryClient.invalidateQueries(['curator', 'jira', 'boards']);
    },
  });
}

/**
 * Transition a JIRA ticket to a new status.
 * 
 * Workflow:
 *   - After Create/Update → transition to "Triage"
 *   - After Submit to CQA → transition to "Staging"
 * 
 * Usage:
 *   const transitionTicket = useTransitionJiraTicket();
 *   transitionTicket.mutate({ ticketKey: 'DSRC-7', targetStatus: 'Triage' });
 */
export function useTransitionJiraTicket() {
  const queryClient = useQueryClient();
  
  return useMutation({
    mutationFn: ({ ticketKey, targetStatus }) => 
      postCurator(`/jira/tickets/${ticketKey}/transition`, { target_status: targetStatus }),
    onSuccess: (data, variables) => {
      // Invalidate the specific ticket query
      queryClient.invalidateQueries(['curator', 'jira', 'tickets', variables.ticketKey]);
      // Invalidate the board tickets list (status changed)
      queryClient.invalidateQueries(['curator', 'jira', 'boards']);
    },
  });
}

