/**
 * useIngestionData Hook
 * 
 * Handles data fetching and processing for the Ingestion & Summary tile.
 * Transforms raw API data into structured module/batch format with aggregation support.
 * 
 * @module feedback-loop/hooks/useIngestionData
 */

import { useMemo } from 'react';
import { useIngestionHistory } from '../api/queries';
import { 
  parseLocalDate, 
  aggregateBatches, 
  getDateExtent,
  getTimeWindowCutoff 
} from '../utils/dateUtils';

/**
 * Process raw ingestion history data into module-grouped structure.
 * 
 * @param {Object} options
 * @param {Object} options.globalFilters - Global filters from context
 * @param {'day'|'week'|'month'} options.mode - Aggregation mode
 * @returns {Object} Processed data, loading state, and error
 */
export function useIngestionData({ globalFilters, mode = 'day' }) {
  // Fetch raw data
  const { data, isLoading, error, refetch } = useIngestionHistory({
    hs: globalFilters?.hs,
    sl: globalFilters?.sl,
    ifd_start: globalFilters?.ifd_start,
    ifd_end: globalFilters?.ifd_end,
  });
  
  // Process data into module-grouped structure
  const processedData = useMemo(() => {
    if (!data?.data || data.data.length === 0) {
      return {
        modules: [],
        dateExtent: { min: new Date(), max: new Date() },
        maxVolume: 1,
        totalCases: 0,
      };
    }
    
    const rows = data.data;
    
    // Step 1: Group by module (HS + SL), then by date, merging Auto/Manual rows
    const byModule = new Map();
    
    rows.forEach(row => {
      const moduleKey = `${row.health_system_code}__${row.service_line}`;
      const dateKey = row._input_file_date;
      const isAuto = String(row.case_status || '').toLowerCase() === 'automated';
      
      // Extract counts
      const total = row.total_count || 0;
      const fullMatch = row.cpt_match_picd_match_icds_match_count || 0;
      const partial = (row.cpt_match_picd_miss_icds_match_count || 0) +
                      (row.cpt_match_picd_match_icds_miss_count || 0) +
                      (row.cpt_match_picd_miss_icds_miss_count || 0) +
                      (row.cpt_miss_picd_match_icds_match_count || 0) +
                      (row.cpt_miss_picd_miss_icds_match_count || 0) +
                      (row.cpt_miss_picd_match_icds_miss_count || 0);
      const miss = row.cpt_miss_picd_miss_icds_miss_count || 0;
      
      if (!byModule.has(moduleKey)) {
        byModule.set(moduleKey, {
          moduleKey,
          hs: row.health_system_code,
          sl: row.service_line,
          byDate: new Map(),
        });
      }
      
      const moduleData = byModule.get(moduleKey);
      
      if (!moduleData.byDate.has(dateKey)) {
        moduleData.byDate.set(dateKey, createEmptyBatch(dateKey));
      }
      
      const batch = moduleData.byDate.get(dateKey);
      batch.total_count += total;
      
      if (isAuto) {
        updateAutoBatch(batch, row, total, fullMatch, partial, miss);
      } else {
        updateManualBatch(batch, row, total, fullMatch, partial, miss);
      }
    });
    
    // Step 2: Convert to array and apply aggregation
    const modules = [];
    let maxVolume = 1;
    let allBatches = [];
    
    byModule.forEach((moduleData) => {
      // Convert date map to array
      const rawBatches = Array.from(moduleData.byDate.values());
      
      // Apply time aggregation (day/week/month)
      const aggregatedBatches = aggregateBatches(rawBatches, mode);
      
      // Get date extent for time window filtering
      const { max: maxDate } = getDateExtent(aggregatedBatches);
      const cutoff = getTimeWindowCutoff(maxDate, mode);
      
      // Filter by time window and sort
      const filteredBatches = cutoff
        ? aggregatedBatches.filter(b => b.batchDate >= cutoff)
        : aggregatedBatches;
      
      const sortedBatches = filteredBatches.sort((a, b) => a.batchDate - b.batchDate);
      
      // Track max volume for scaling
      sortedBatches.forEach(b => {
        if (b.total_count > maxVolume) maxVolume = b.total_count;
      });
      
      allBatches.push(...sortedBatches);
      
      modules.push({
        moduleKey: moduleData.moduleKey,
        hs: moduleData.hs,
        sl: moduleData.sl,
        batches: sortedBatches,
        // Pre-compute totals for quick access
        totalCases: sortedBatches.reduce((sum, b) => sum + b.total_count, 0),
        autoTotal: sortedBatches.reduce((sum, b) => sum + b.auto_total, 0),
        manualTotal: sortedBatches.reduce((sum, b) => sum + b.manual_total, 0),
      });
    });
    
    // Sort modules alphabetically
    modules.sort((a, b) => a.moduleKey.localeCompare(b.moduleKey));
    
    // Get global date extent
    const dateExtent = getDateExtent(allBatches);
    
    // Calculate total cases
    const totalCases = modules.reduce((sum, m) => sum + m.totalCases, 0);
    
    return {
      modules,
      dateExtent,
      maxVolume,
      totalCases,
    };
  }, [data, mode]);
  
  return {
    ...processedData,
    isLoading,
    error,
    refetch,
    rawData: data,
  };
}

// =============================================================================
// Helper Functions
// =============================================================================

/**
 * Create an empty batch object with all fields initialized.
 */
function createEmptyBatch(dateKey) {
  return {
    date: dateKey,
    batchDate: parseLocalDate(dateKey),
    total_count: 0,
    // Auto summary
    auto_total: 0,
    auto_full: 0,
    auto_partial: 0,
    auto_miss: 0,
    auto_revisions: 0,
    // Manual summary
    manual_total: 0,
    manual_full: 0,
    manual_partial: 0,
    manual_miss: 0,
    // Auto 8-category breakdown
    auto_cpt_match_picd_match_icds_match: 0,
    auto_cpt_match_picd_miss_icds_match: 0,
    auto_cpt_match_picd_match_icds_miss: 0,
    auto_cpt_match_picd_miss_icds_miss: 0,
    auto_cpt_miss_picd_match_icds_match: 0,
    auto_cpt_miss_picd_miss_icds_match: 0,
    auto_cpt_miss_picd_match_icds_miss: 0,
    auto_cpt_miss_picd_miss_icds_miss: 0,
    // Manual 8-category breakdown
    manual_cpt_match_picd_match_icds_match: 0,
    manual_cpt_match_picd_miss_icds_match: 0,
    manual_cpt_match_picd_match_icds_miss: 0,
    manual_cpt_match_picd_miss_icds_miss: 0,
    manual_cpt_miss_picd_match_icds_match: 0,
    manual_cpt_miss_picd_miss_icds_match: 0,
    manual_cpt_miss_picd_match_icds_miss: 0,
    manual_cpt_miss_picd_miss_icds_miss: 0,
  };
}

/**
 * Update batch with automated case data.
 */
function updateAutoBatch(batch, row, total, fullMatch, partial, miss) {
  batch.auto_total += total;
  batch.auto_full += fullMatch;
  batch.auto_partial += partial;
  batch.auto_miss += miss;
  batch.auto_revisions += partial + miss;
  
  // 8-category breakdown
  batch.auto_cpt_match_picd_match_icds_match += row.cpt_match_picd_match_icds_match_count || 0;
  batch.auto_cpt_match_picd_miss_icds_match += row.cpt_match_picd_miss_icds_match_count || 0;
  batch.auto_cpt_match_picd_match_icds_miss += row.cpt_match_picd_match_icds_miss_count || 0;
  batch.auto_cpt_match_picd_miss_icds_miss += row.cpt_match_picd_miss_icds_miss_count || 0;
  batch.auto_cpt_miss_picd_match_icds_match += row.cpt_miss_picd_match_icds_match_count || 0;
  batch.auto_cpt_miss_picd_miss_icds_match += row.cpt_miss_picd_miss_icds_match_count || 0;
  batch.auto_cpt_miss_picd_match_icds_miss += row.cpt_miss_picd_match_icds_miss_count || 0;
  batch.auto_cpt_miss_picd_miss_icds_miss += row.cpt_miss_picd_miss_icds_miss_count || 0;
}

/**
 * Update batch with manual case data.
 */
function updateManualBatch(batch, row, total, fullMatch, partial, miss) {
  batch.manual_total += total;
  batch.manual_full += fullMatch;
  batch.manual_partial += partial;
  batch.manual_miss += miss;
  
  // 8-category breakdown
  batch.manual_cpt_match_picd_match_icds_match += row.cpt_match_picd_match_icds_match_count || 0;
  batch.manual_cpt_match_picd_miss_icds_match += row.cpt_match_picd_miss_icds_match_count || 0;
  batch.manual_cpt_match_picd_match_icds_miss += row.cpt_match_picd_match_icds_miss_count || 0;
  batch.manual_cpt_match_picd_miss_icds_miss += row.cpt_match_picd_miss_icds_miss_count || 0;
  batch.manual_cpt_miss_picd_match_icds_match += row.cpt_miss_picd_match_icds_match_count || 0;
  batch.manual_cpt_miss_picd_miss_icds_match += row.cpt_miss_picd_miss_icds_match_count || 0;
  batch.manual_cpt_miss_picd_match_icds_miss += row.cpt_miss_picd_match_icds_miss_count || 0;
  batch.manual_cpt_miss_picd_miss_icds_miss += row.cpt_miss_picd_miss_icds_miss_count || 0;
}

export default useIngestionData;

