import { useQuery, useMutation, useQueryClient } from '@tanstack/react-query';
import api from '@/services/api';
import { processCases } from '../utils/dataProcessor';

export const useRuleIds = (filters = {}) => {
  return useQuery({
    queryKey: ['ruleIds', filters],
    queryFn: async () => {
      const params = new URLSearchParams();
      if (filters.health_system) params.append('health_system', filters.health_system);
      
      const response = await api.get(`/coding_quality/rule_ids?${params.toString()}`);
      return response.rows || [];
    },
    staleTime: 30 * 60 * 1000, // 30 minutes
    refetchOnMount: false,
    refetchOnWindowFocus: false,
  });
};

export const useCodingQualitySummary = (ruleId, filters = {}) => {
  return useQuery({
    queryKey: ['codingQualitySummary', ruleId, filters],
    queryFn: async () => {
      if (!ruleId) return [];
      
      const params = new URLSearchParams();
      params.append('rule_id', ruleId);
      if (filters.health_system) params.append('health_system', filters.health_system);
      if (filters.limit) params.append('limit', filters.limit);

      const response = await api.get(`/coding_quality/summary?${params.toString()}`);
      const rawData = response.rows || [];

      // Process cases: map column names + compute categories
      const processedData = processCases(rawData);

      return processedData;
    },
    enabled: !!ruleId,
    staleTime: 30 * 60 * 1000, // 30 minutes - data doesn't change often
    refetchOnMount: false, // Use cache when navigating back
    refetchOnWindowFocus: false,
  });
};

// --- Comment System Hooks ---

// Fetch comments for a specific case
export const useCaseComments = (caseId) => {
  return useQuery({
    queryKey: ['comments', caseId],
    queryFn: async () => {
      if (!caseId) return [];
      const response = await api.get(`/coding_quality/comments?case_id=${caseId}`);
      // Ensure uniqueness of comments by ID to prevent duplicate key warnings
      // API might return 'rows' (like other endpoints) or 'comments'
      const comments = response.rows || response.comments || [];
      const uniqueComments = Array.from(new Map(comments.map(c => [c.comment_id, c])).values());
      return uniqueComments;
    },
    enabled: !!caseId,
    staleTime: Infinity, // Only fetch once per session unless invalidated
    refetchOnWindowFocus: false,
    refetchOnMount: false
  });
};

// Fetch ALL comments for a specific rule
export const useRuleComments = (ruleId) => {
  return useQuery({
    queryKey: ['comments', 'rule', ruleId],
    queryFn: async () => {
      if (!ruleId) return [];
      // Assuming the backend supports filtering comments by rule_id directly
      const response = await api.get(`/coding_quality/comments?rule_id=${ruleId}`);
      const comments = response.rows || response.comments || [];
      return comments;
    },
    enabled: !!ruleId,
    staleTime: Infinity,
    refetchOnWindowFocus: false,
    refetchOnMount: false
  });
};

// Add a new comment
export const useAddComment = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ caseId, location, codeValue, commentText }) => {
      const payload = {
        case_id: caseId,
        comment_location: location,
        code_value: codeValue,
        comment_text: commentText,
      };
      const response = await api.post('/coding_quality/comments', payload);
      return response.comment; // Expecting backend to return the created comment object
    },
    onSuccess: (newComment, variables) => {
      // Optimistic Update:
      // We merge the returned comment (if any) with the variables we sent.
      
      queryClient.setQueryData(['comments', variables.caseId], (oldComments = []) => {
        const optimisticComment = {
            // Defaults for display
            comment_id: newComment?.comment_id || `temp-${Date.now()}`, // Prefer backend ID
            created_at: new Date().toISOString(),
            user_email: 'You', // Placeholder
            
            // Overwrite with actual backend response
            ...(newComment || {}),
            
            // ENFORCE routing fields to match the UI context where it was created.
            comment_location: variables.location,
            code_value: variables.codeValue,
            case_id: variables.caseId,
            comment_text: variables.commentText 
        };
        
        // Add to top of list
        const updatedList = [optimisticComment, ...oldComments];
        
        // DEDUPLICATE: If backend ID matches an existing optimistic ID (rare but possible)
        // or if we have duplicates for any reason.
        const uniqueMap = new Map(updatedList.map(c => [c.comment_id, c]));
        return Array.from(uniqueMap.values());
      });

      // Invalidate ALL comment queries (case-level and rule-level) to refresh counts
      queryClient.invalidateQueries({ queryKey: ['comments'] });
    },
  });
};

// Update an existing comment
export const useUpdateComment = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ commentId, caseId, commentText }) => {
      const payload = { comment_text: commentText };
      const response = await api.put(`/coding_quality/comments/${commentId}`, payload);
      return response.comment;
    },
    onSuccess: (updatedComment, variables) => {
      queryClient.setQueryData(['comments', variables.caseId], (oldComments = []) => {
        return oldComments.map((c) => (c.comment_id === variables.commentId ? { ...c, ...updatedComment } : c));
      });
      // Invalidate ALL comment queries (case-level and rule-level) to refresh counts
      queryClient.invalidateQueries({ queryKey: ['comments'] });
    },
  });
};

// Delete a comment
export const useDeleteComment = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ commentId, caseId }) => {
      await api.delete(`/coding_quality/comments/${commentId}?case_id=${caseId}`);
      return commentId;
    },
    onSuccess: (deletedId, variables) => {
      queryClient.setQueryData(['comments', variables.caseId], (oldComments = []) => {
        return oldComments.filter((c) => c.comment_id !== variables.commentId);
      });
      // Invalidate ALL comment queries (case-level and rule-level) to refresh counts
      queryClient.invalidateQueries({ queryKey: ['comments'] });
    },
  });
};


// =============================================================================
// Kaleidoscope Configuration Hooks
// =============================================================================

/**
 * Fetch configurations visible to the current user.
 * 
 * @param {string} ruleId - Optional rule ID to filter by
 * @param {Object} options - Query options
 * @param {boolean} options.includeGlobal - Include global configs (default true)
 */
export const useConfigurations = (ruleId, options = {}) => {
  const { includeGlobal = true } = options;
  
  return useQuery({
    queryKey: ['configurations', ruleId, { includeGlobal }],
    queryFn: async () => {
      const params = new URLSearchParams();
      if (ruleId) params.append('rule_id', ruleId);
      params.append('include_global', includeGlobal.toString());
      
      const response = await api.get(`/coding_quality/configs?${params.toString()}`);
      return response.rows || [];
    },
    staleTime: 10 * 60 * 1000, // 10 minutes
    refetchOnMount: false,
    refetchOnWindowFocus: false,
  });
};

/**
 * Create a new configuration.
 * 
 * Returns a mutation that accepts:
 * - configName: Display name (required)
 * - configDescription: Short description (optional)
 * - ruleId: Rule ID this applies to (optional, null for global)
 * - isGlobal: If true, applies to all rules (default false)
 * - isPublic: If true, visible to all users (default false)
 * - configJson: Full configuration as JSON string (required)
 */
export const useCreateConfiguration = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ configName, configDescription, ruleId, isGlobal, isPublic, configJson }) => {
      const payload = {
        config_name: configName,
        config_description: configDescription || null,
        rule_id: ruleId || null,
        is_global: isGlobal || false,
        is_public: isPublic || false,
        config_json: typeof configJson === 'string' ? configJson : JSON.stringify(configJson),
      };
      const response = await api.post('/coding_quality/configs', payload);
      return response;
    },
    onSuccess: (newConfig, variables) => {
      // Invalidate the configurations list to refetch
      queryClient.invalidateQueries({ queryKey: ['configurations'] });
    },
  });
};

/**
 * Update an existing configuration.
 * 
 * Returns a mutation that accepts:
 * - configId: ID of config to update (required)
 * - configName: New display name (optional)
 * - configDescription: New description (optional)
 * - isGlobal: New global flag (optional)
 * - isPublic: New public flag (optional)
 * - configJson: New configuration JSON (optional)
 */
export const useUpdateConfiguration = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ configId, configName, configDescription, isGlobal, isPublic, configJson }) => {
      const payload = {};
      if (configName !== undefined) payload.config_name = configName;
      if (configDescription !== undefined) payload.config_description = configDescription;
      if (isGlobal !== undefined) payload.is_global = isGlobal;
      if (isPublic !== undefined) payload.is_public = isPublic;
      if (configJson !== undefined) {
        payload.config_json = typeof configJson === 'string' ? configJson : JSON.stringify(configJson);
      }
      
      const response = await api.patch(`/coding_quality/configs/${configId}`, payload);
      return response;
    },
    onSuccess: (updatedConfig, variables) => {
      // Invalidate the configurations list to refetch
      queryClient.invalidateQueries({ queryKey: ['configurations'] });
    },
  });
};

/**
 * Delete a configuration (soft delete).
 * 
 * Returns a mutation that accepts:
 * - configId: ID of config to delete (required)
 */
export const useDeleteConfiguration = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ configId }) => {
      await api.delete(`/coding_quality/configs/${configId}`);
      return configId;
    },
    onSuccess: (deletedId) => {
      // Invalidate the configurations list to refetch
      queryClient.invalidateQueries({ queryKey: ['configurations'] });
    },
  });
};


// =============================================================================
// EXCLUSION RULES HOOKS
// =============================================================================

/**
 * Fetch exclusion rules for a specific sample (rule_id).
 * 
 * @param {string} ruleId - The sample/dataset rule_id
 * @param {object} options - Query options
 * @param {boolean} options.includeDisabled - Include disabled rules
 */
export const useExclusionRules = (ruleId, options = {}) => {
  const { includeDisabled = false } = options;
  
  return useQuery({
    queryKey: ['exclusionRules', ruleId, { includeDisabled }],
    queryFn: async () => {
      if (!ruleId) return [];
      const params = new URLSearchParams();
      params.append('rule_id', ruleId);
      if (includeDisabled) params.append('include_disabled', 'true');
      
      const response = await api.get(`/coding_quality/exclusion_rules?${params.toString()}`);
      return response.rows || [];
    },
    enabled: !!ruleId,
    staleTime: 5 * 60 * 1000, // 5 minutes
    refetchOnWindowFocus: false,
  });
};

/**
 * Create a new exclusion rule.
 * 
 * Returns a mutation that accepts:
 * - ruleId: The sample/dataset rule_id (required)
 * - ruleName: Display name for the rule (required)
 * - conditions: Array of condition objects (required)
 * - logic: 'AND' or 'OR' (optional, default 'AND')
 */
export const useCreateExclusionRule = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ ruleId, ruleName, conditions, logic = 'AND' }) => {
      const payload = {
        rule_id: ruleId,
        rule_name: ruleName,
        conditions,
        logic,
      };
      const response = await api.post('/coding_quality/exclusion_rules', payload);
      return response.rule;
    },
    onSuccess: (newRule, variables) => {
      // Invalidate the exclusion rules list to refetch
      queryClient.invalidateQueries({ queryKey: ['exclusionRules', variables.ruleId] });
    },
  });
};

/**
 * Update an existing exclusion rule.
 * 
 * Returns a mutation that accepts:
 * - ruleIdPk: Primary key of the rule (required)
 * - ruleId: The sample rule_id (for cache invalidation)
 * - updates: Object with fields to update (ruleName, conditions, logic, isEnabled)
 */
export const useUpdateExclusionRule = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ ruleIdPk, updates }) => {
      const payload = {};
      if (updates.ruleName !== undefined) payload.rule_name = updates.ruleName;
      if (updates.conditions !== undefined) payload.conditions = updates.conditions;
      if (updates.logic !== undefined) payload.logic = updates.logic;
      if (updates.isEnabled !== undefined) payload.is_enabled = updates.isEnabled;
      
      const response = await api.put(`/coding_quality/exclusion_rules/${ruleIdPk}`, payload);
      return response.rule;
    },
    onSuccess: (updatedRule) => {
      // Invalidate all exclusion rules queries
      queryClient.invalidateQueries({ queryKey: ['exclusionRules'] });
    },
  });
};

/**
 * Delete an exclusion rule (soft delete).
 * 
 * Returns a mutation that accepts:
 * - ruleIdPk: Primary key of the rule (required)
 * - ruleId: The sample rule_id (for cache invalidation)
 */
export const useDeleteExclusionRule = () => {
  const queryClient = useQueryClient();

  return useMutation({
    mutationFn: async ({ ruleIdPk }) => {
      await api.delete(`/coding_quality/exclusion_rules/${ruleIdPk}`);
      return ruleIdPk;
    },
    onSuccess: () => {
      // Invalidate all exclusion rules queries
      queryClient.invalidateQueries({ queryKey: ['exclusionRules'] });
    },
  });
};
