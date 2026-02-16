/**
 * React Query hooks for Customer Validation module
 * 
 * Fetches from /api/customer_validation/* (constitution cases table)
 * 
 * Supports multiple data sources via rule_id selection.
 * Cases span multiple service lines (RAD, SURG, PATH, BSP).
 */

import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import api from '@/services/api';

/**
 * Fetch available data sources (rule_ids) for customer validation
 * Returns list of sources with case counts for selection in the UI
 */
export const useValidationSources = (options = {}) => {
  return useQuery({
    queryKey: ['validation-sources'],
    queryFn: async () => {
      const response = await api.get('/customer_validation/sources');
      return response.sources || [];
    },
    staleTime: 5 * 60 * 1000, // 5 minutes
    ...options,
  });
};

/**
 * Fetch validation cases from the constitution table
 * Can filter by rule_id to load specific datasets
 * 
 * @param {string} ruleId - Optional rule_id to filter by specific dataset
 * @param {object} options - React Query options
 */
export const useValidationCases = (ruleId = null, options = {}) => {
  return useQuery({
    queryKey: ['validation-cases', ruleId],
    queryFn: async () => {
      const params = new URLSearchParams();
      if (ruleId) {
        params.append('rule_id', ruleId);
      }
      
      const url = `/api/customer_validation/cases${params.toString() ? `?${params}` : ''}`;
      const response = await fetch(url);
      
      if (!response.ok) {
        throw new Error(`Failed to fetch validation cases: ${response.status}`);
      }
      
      const data = await response.json();
      return data.rows || [];
    },
    staleTime: 30 * 60 * 1000, // 30 minutes - data is static
    ...options,
  });
};

/**
 * Fetch summary statistics for validation cases
 */
export const useValidationSummary = (options = {}) => {
  return useQuery({
    queryKey: ['validation-summary'],
    queryFn: async () => {
      const response = await fetch('/api/customer_validation/summary');
      
      if (!response.ok) {
        throw new Error(`Failed to fetch validation summary: ${response.status}`);
      }
      
      const data = await response.json();
      return data.summary || {};
    },
    staleTime: 30 * 60 * 1000, // 30 minutes
    ...options,
  });
};


// =============================================================================
// Case Status Hooks (Constitutional flag, Case Note)
// =============================================================================

/**
 * Update case status (constitutional flag)
 * 
 * @example
 * const updateStatus = useUpdateCaseStatus();
 * updateStatus.mutate({ caseId: 'xyz', isConstitutionalCase: true });
 */
export const useUpdateCaseStatus = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ caseId, isConstitutionalCase }) => {
      const payload = {};
      if (isConstitutionalCase !== undefined) {
        payload.is_constitutional_case = isConstitutionalCase;
      }
      
      const response = await api.put(`/customer_validation/cases/${caseId}/status`, payload);
      return response.case;
    },
    onSuccess: (updatedCase, variables) => {
      // Invalidate case queries to refresh data
      queryClient.invalidateQueries({ queryKey: ['validation-cases'] });
    },
  });
};


// =============================================================================
// Feedback Hooks
// =============================================================================

/**
 * Fetch feedback for a specific code (current + history)
 */
export const useCodeFeedback = (caseId, codeValue, codeType, options = {}) => {
  return useQuery({
    queryKey: ['validation-feedback', caseId, codeValue, codeType],
    queryFn: async () => {
      if (!caseId || !codeValue || !codeType) return { current: null, history: [] };
      
      const response = await api.get('/customer_validation/feedback', {
        params: { case_id: caseId, code_value: codeValue, code_type: codeType }
      });
      
      return {
        current: response.current || null,
        history: response.history || [],
      };
    },
    enabled: !!(caseId && codeValue && codeType),
    staleTime: 0, // Always refetch after invalidation
    ...options,
  });
};

/**
 * Fetch all feedback for a case
 */
export const useCaseFeedback = (caseId, options = {}) => {
  return useQuery({
    queryKey: ['validation-feedback', 'case', caseId],
    queryFn: async () => {
      if (!caseId) return [];
      
      const response = await api.get('/customer_validation/feedback', {
        params: { case_id: caseId }
      });
      
      return response.feedback_list || [];
    },
    enabled: !!caseId,
    staleTime: 60 * 1000, // 1 minute
    ...options,
  });
};

/**
 * Fetch feedback summaries for multiple cases (for case list)
 */
export const useFeedbackSummaries = (caseIds, options = {}) => {
  return useQuery({
    queryKey: ['validation-feedback', 'summaries', caseIds?.join(',')],
    queryFn: async () => {
      if (!caseIds || caseIds.length === 0) return [];
      
      const response = await api.post('/customer_validation/feedback/summary', caseIds);
      return response.summaries || [];
    },
    enabled: !!(caseIds && caseIds.length > 0),
    staleTime: 60 * 1000, // 1 minute
    ...options,
  });
};

/**
 * Submit new feedback for a code
 * Moves any existing current feedback to history
 */
export const useSubmitFeedback = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ caseId, codeValue, codeType, feedbackType, comment }) => {
      const payload = {
        case_id: caseId,
        code_value: codeValue,
        code_type: codeType,
        feedback_type: feedbackType,
        comment: comment || null,
      };
      const response = await api.post('/customer_validation/feedback', payload);
      return response.feedback;
    },
    onSuccess: (newFeedback, variables) => {
      // Invalidate specific code feedback - force immediate refetch
      queryClient.invalidateQueries({
        queryKey: ['validation-feedback', variables.caseId, variables.codeValue, variables.codeType],
        refetchType: 'active',
      });
      // Invalidate case-level feedback
      queryClient.invalidateQueries({
        queryKey: ['validation-feedback', 'case', variables.caseId],
        refetchType: 'active',
      });
      // Invalidate summaries
      queryClient.invalidateQueries({
        queryKey: ['validation-feedback', 'summaries'],
        refetchType: 'active',
      });
    },
  });
};

/**
 * Update comment on existing feedback
 */
export const useUpdateFeedback = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ feedbackId, comment }) => {
      const payload = { comment: comment || null };
      const response = await api.put(`/customer_validation/feedback/${feedbackId}`, payload);
      return response.feedback;
    },
    onSuccess: (updatedFeedback) => {
      // Invalidate all feedback queries to refresh
      queryClient.invalidateQueries({ queryKey: ['validation-feedback'] });
    },
  });
};

/**
 * Delete a feedback entry
 */
export const useDeleteFeedback = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ feedbackId }) => {
      await api.delete(`/customer_validation/feedback/${feedbackId}`);
      return feedbackId;
    },
    onSuccess: () => {
      // Invalidate all feedback queries to refresh
      queryClient.invalidateQueries({ queryKey: ['validation-feedback'] });
    },
  });
};

