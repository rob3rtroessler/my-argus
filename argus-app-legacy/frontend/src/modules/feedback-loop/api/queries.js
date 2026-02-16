/**
 * React Query hooks for Feedback Loop API
 */
import { useQuery } from '@tanstack/react-query';

const API_BASE = '/api/fbl';

/**
 * Fetch helper with error handling
 */
async function fetchFbl(endpoint, params = {}) {
  const searchParams = new URLSearchParams();
  
  Object.entries(params).forEach(([key, value]) => {
    if (value !== null && value !== undefined && value !== '') {
      if (Array.isArray(value)) {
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
    throw new Error(error.error || error.detail || `HTTP ${response.status}`);
  }
  
  return response.json();
}


// =============================================================================
// Ingestion History
// =============================================================================

/**
 * Fetch batch ingestion history
 * 
 * @param {Object} params
 * @param {string[]} params.hs - Health system codes
 * @param {string[]} params.sl - Service lines
 * @param {string} params.ifd_start - Input file date start (YYYY-MM-DD)
 * @param {string} params.ifd_end - Input file date end (YYYY-MM-DD)
 */
export function useIngestionHistory({ hs, sl, ifd_start, ifd_end } = {}) {
  return useQuery({
    queryKey: ['fbl', 'ingestion_history', { hs, sl, ifd_start, ifd_end }],
    queryFn: () => fetchFbl('/ingestion_history', { hs, sl, ifd_start, ifd_end }),
    staleTime: 5 * 60 * 1000, // 5 minutes
    refetchOnWindowFocus: false,
  });
}


// =============================================================================
// Thresholds (for confidence contextualization)
// =============================================================================

/**
 * Fetch threshold configuration for CPT and ICD confidence visualization
 * 
 * @param {Object} params
 * @param {string} params.hs - Health system code (required)
 * @param {string} params.sl - Service line (required)
 * @param {string} params.category - Automation category (e.g., 'MR', 'IR')
 */
export function useThresholds({ hs, sl, category } = {}, options = {}) {
  return useQuery({
    queryKey: ['fbl', 'thresholds', { hs, sl, category }],
    queryFn: () => fetchFbl('/thresholds', { hs, sl, category }),
    enabled: Boolean(hs && sl),
    staleTime: 30 * 60 * 1000, // 30 minutes (thresholds rarely change)
    refetchOnWindowFocus: false,
    ...options,
  });
}


// =============================================================================
// Codeset Summary
// =============================================================================

/**
 * Fetch codeset summary aggregations with FULL breakdown per codeset.
 * Returns auto/manual × full/partial/miss counts for each codeset.
 * 
 * @param {Object} params
 * @param {string} params.hs - Health system code (required)
 * @param {string} params.sl - Service line (required)
 * @param {string} params.case_status - 'Automated' or 'Manual' (optional, for sorting)
 * @param {string} params.match_type - 'full', 'partial', or 'miss' (optional, for sorting)
 * @param {string[]} params.batch_dates - Batch dates
 * @param {string} params.sort_by - Field to sort by (e.g., 'manual_full', 'auto_miss')
 * @param {number} params.limit - Max results
 */
export function useCodesetSummary({ hs, sl, case_status, match_type, match_category, batch_dates, sort_by, limit } = {}, options = {}) {
  return useQuery({
    queryKey: ['fbl', 'codeset_summary', { hs, sl, case_status, match_type, match_category, batch_dates, sort_by, limit }],
    // Don't pass limit if undefined - let backend use its default (100000)
    queryFn: () => fetchFbl('/codeset_summary', { 
      hs, sl, case_status, match_type, match_category, batch_dates, sort_by, 
      ...(limit !== undefined && { limit }) 
    }),
    // Only hs and sl are required now
    enabled: Boolean(hs && sl),
    staleTime: 5 * 60 * 1000,
    refetchOnWindowFocus: false,
    ...options,
  });
}


// =============================================================================
// Codeset Detail
// =============================================================================

/**
 * Fetch case-level data for a specific codeset
 * 
 * @param {Object} params
 * @param {string} params.hs - Health system code (required)
 * @param {string} params.sl - Service line (required)
 * @param {string} params.cpt - CPT code(s) (required)
 * @param {string} params.icd - ICD code(s) (required)
 * @param {string[]} params.batch_dates - Batch dates (required)
 * @param {string} params.case_status - Case status (default: Manual)
 */
export function useCodesetDetail({ hs, sl, cpt, icd, batch_dates, case_status = 'Manual' } = {}, options = {}) {
  return useQuery({
    queryKey: ['fbl', 'codeset_detail', { hs, sl, cpt, icd, batch_dates, case_status }],
    queryFn: () => fetchFbl('/codeset_detail', { hs, sl, cpt, icd, batch_dates, case_status }),
    enabled: Boolean(hs && sl && cpt && icd && batch_dates?.length > 0),
    staleTime: 5 * 60 * 1000,
    refetchOnWindowFocus: false,
    ...options,
  });
}

