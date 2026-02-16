// E/M Analytics API Hooks
import { useQuery } from '@tanstack/react-query';
import api from '@/services/api';

/**
 * Fetch raw EM patterns data for client-side aggregation.
 * 
 * @param {string} healthSystem - Health system to fetch data for (e.g., 'HFHS', 'MGB')
 * @param {object} options - Query options
 */
export const useEMPatternsRaw = (healthSystem = 'HFHS', options = {}) => {
  return useQuery({
    queryKey: ['emPatternsRaw', healthSystem],
    queryFn: async () => {
      const response = await api.get('/em_analytics/raw', {
        params: { health_system: healthSystem }
      });
      return response.rows || [];
    },
    staleTime: 10 * 60 * 1000, // 10 minutes
    refetchOnWindowFocus: false,
    enabled: !!healthSystem,
    ...options,
  });
};

/**
 * Fetch EM summary statistics.
 * 
 * @param {string} healthSystem - Health system to fetch data for
 */
export const useEMSummary = (healthSystem = 'HFHS') => {
  return useQuery({
    queryKey: ['emSummary', healthSystem],
    queryFn: async () => {
      const response = await api.get('/em_analytics/summary', {
        params: { health_system: healthSystem }
      });
      return response.stats || {};
    },
    staleTime: 10 * 60 * 1000,
    refetchOnWindowFocus: false,
    enabled: !!healthSystem,
  });
};

/**
 * Fetch filter options for dropdowns.
 * 
 * @param {string} healthSystem - Health system to fetch filters for
 */
export const useEMFilterOptions = (healthSystem = 'HFHS') => {
  return useQuery({
    queryKey: ['emFilterOptions', healthSystem],
    queryFn: async () => {
      const response = await api.get('/em_analytics/filters', {
        params: { health_system: healthSystem }
      });
      return response.options || { categories: [], specialties: [] };
    },
    staleTime: 30 * 60 * 1000, // 30 minutes - filter options don't change often
    refetchOnWindowFocus: false,
    enabled: !!healthSystem,
  });
};

/**
 * Fetch available data sources (health systems) with summary stats.
 * Used by the data source modal.
 * 
 * @param {object} options - Query options (e.g., { enabled: boolean })
 */
export const useEMDataSources = (options = {}) => {
  return useQuery({
    queryKey: ['emDataSources'],
    queryFn: async () => {
      const response = await api.get('/em_analytics/sources');
      return response.sources || [];
    },
    staleTime: 30 * 60 * 1000, // 30 minutes
    refetchOnWindowFocus: false,
    ...options,
  });
};

/**
 * Fetch CMS benchmark data for E/M billing patterns.
 * Used for comparing actual provider patterns against national benchmarks.
 * 
 * @param {object} filters - Optional filters { specialty, subcategory }
 * @param {object} options - Query options
 */
export const useEMBenchmark = (filters = {}, options = {}) => {
  const { specialty, subcategory } = filters;
  
  return useQuery({
    queryKey: ['emBenchmark', specialty, subcategory],
    queryFn: async () => {
      const params = {};
      if (specialty) params.specialty = specialty;
      if (subcategory) params.subcategory = subcategory;
      
      const response = await api.get('/em_analytics/benchmark', { params });
      return response.rows || [];
    },
    staleTime: 30 * 60 * 1000, // 30 minutes - benchmark data doesn't change
    refetchOnWindowFocus: false,
    ...options,
  });
};
