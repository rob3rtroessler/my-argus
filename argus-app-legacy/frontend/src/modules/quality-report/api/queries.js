/**
 * React Query hooks for Quality Report module
 * 
 * Fetches from /api/quality_report/* (sampled cases table)
 * instead of /api/coding_quality/* (full cases table)
 * 
 * NOTE: This is SEPARATE from coding-quality hooks.
 * Only rule IDs and cases that exist in the sampled table are returned.
 */

import { useQuery } from '@tanstack/react-query';

/**
 * Fetch rule IDs from the SAMPLED CASES table only
 * (NOT the full internal analytics table)
 */
export const useQualityReportRuleIds = (filters = {}, options = {}) => {
  return useQuery({
    queryKey: ['quality-report-rule-ids', filters],
    queryFn: async () => {
      const params = new URLSearchParams();
      if (filters.health_system) params.append('health_system', filters.health_system);
      
      const response = await fetch(`/api/quality_report/rule_ids?${params.toString()}`);
      
      if (!response.ok) {
        throw new Error(`Failed to fetch rule IDs: ${response.status}`);
      }
      
      const data = await response.json();
      return data.rows || [];
    },
    staleTime: 30 * 60 * 1000, // 30 minutes
    ...options,
  });
};

/**
 * Fetch sampled cases for a rule ID (customer-facing reports)
 */
export const useQualityReportCases = (ruleId, options = {}) => {
  return useQuery({
    queryKey: ['quality-report-cases', ruleId],
    queryFn: async () => {
      if (!ruleId) return null;
      
      const params = new URLSearchParams({ rule_id: ruleId });
      const response = await fetch(`/api/quality_report/cases?${params}`);
      
      if (!response.ok) {
        throw new Error(`Failed to fetch cases: ${response.status}`);
      }
      
      const data = await response.json();
      return data.rows || [];
    },
    enabled: !!ruleId,
    staleTime: 5 * 60 * 1000, // 5 minutes
    ...options,
  });
};

