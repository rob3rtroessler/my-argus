/**
 * useBatchSelection Hook
 * 
 * Manages batch selection state with a clean API.
 * Supports multi-select, select all, select none, and reset to latest.
 * 
 * Selection state: { [moduleKey]: Set<batchDate> }
 * 
 * @module feedback-loop/hooks/useBatchSelection
 */

import { useState, useCallback, useMemo, useEffect } from 'react';
import { parseLocalDate } from '../utils/dateUtils';

/**
 * Hook for managing batch selection state.
 * 
 * @param {Array} modules - Array of module objects with batches
 * @param {Object} options - Configuration options
 * @param {boolean} options.autoSelectLatest - Auto-select latest batch on load
 * @returns {Object} Selection state and handlers
 */
export function useBatchSelection(modules, options = {}) {
  const { autoSelectLatest = true } = options;
  
  // Selection state: { [moduleKey]: Set<batchDate> }
  const [selectedBatches, setSelectedBatches] = useState({});
  
  // Track which module is "focused" (expanded in adaptive view)
  const [focusedModule, setFocusedModule] = useState(null);
  
  // ==========================================================================
  // Auto-select latest batch on initial load
  // ==========================================================================
  
  useEffect(() => {
    if (autoSelectLatest && modules.length > 0 && Object.keys(selectedBatches).length === 0) {
      const latest = {};
      modules.forEach(module => {
        if (module.batches.length > 0) {
          const sorted = [...module.batches].sort((a, b) => 
            parseLocalDate(b.date) - parseLocalDate(a.date)
          );
          latest[module.moduleKey] = new Set([sorted[0].date]);
        }
      });
      setSelectedBatches(latest);
      
      // Focus the first module by default
      if (modules.length > 0) {
        setFocusedModule(modules[0].moduleKey);
      }
    }
  }, [modules, autoSelectLatest]); // Don't include selectedBatches to avoid loops
  
  // ==========================================================================
  // Selection Handlers
  // ==========================================================================
  
  /**
   * Toggle selection of a single batch.
   */
  const toggleBatch = useCallback((moduleKey, batchDate) => {
    setSelectedBatches(prev => {
      const next = { ...prev };
      const current = next[moduleKey] || new Set();
      const newSet = new Set(current);
      
      if (newSet.has(batchDate)) {
        newSet.delete(batchDate);
      } else {
        newSet.add(batchDate);
      }
      
      next[moduleKey] = newSet;
      return next;
    });
    
    // Focus this module when interacting with it
    setFocusedModule(moduleKey);
  }, []);
  
  /**
   * Select or deselect all batches for a module.
   */
  const toggleAllForModule = useCallback((moduleKey) => {
    const module = modules.find(m => m.moduleKey === moduleKey);
    if (!module) return;
    
    setSelectedBatches(prev => {
      const currentSet = prev[moduleKey] || new Set();
      const allDates = module.batches.map(b => b.date);
      
      // If all selected, clear; otherwise select all
      if (allDates.every(d => currentSet.has(d))) {
        return { ...prev, [moduleKey]: new Set() };
      } else {
        return { ...prev, [moduleKey]: new Set(allDates) };
      }
    });
    
    setFocusedModule(moduleKey);
  }, [modules]);
  
  /**
   * Select all batches across all modules.
   */
  const selectAll = useCallback(() => {
    const allSelected = {};
    modules.forEach(module => {
      allSelected[module.moduleKey] = new Set(module.batches.map(b => b.date));
    });
    setSelectedBatches(allSelected);
  }, [modules]);
  
  /**
   * Clear all selections.
   */
  const selectNone = useCallback(() => {
    setSelectedBatches({});
  }, []);
  
  /**
   * Reset to latest batch per module.
   */
  const resetToLatest = useCallback(() => {
    const latest = {};
    modules.forEach(module => {
      if (module.batches.length > 0) {
        const sorted = [...module.batches].sort((a, b) => 
          parseLocalDate(b.date) - parseLocalDate(a.date)
        );
        latest[module.moduleKey] = new Set([sorted[0].date]);
      }
    });
    setSelectedBatches(latest);
  }, [modules]);
  
  /**
   * Select a specific date across all modules that have batches on that date.
   */
  const selectDate = useCallback((targetDate) => {
    setSelectedBatches(prev => {
      const next = { ...prev };
      
      modules.forEach(module => {
        const batch = module.batches.find(b => b.date === targetDate);
        if (batch) {
          const current = next[module.moduleKey] || new Set();
          const newSet = new Set(current);
          
          if (newSet.has(targetDate)) {
            newSet.delete(targetDate);
          } else {
            newSet.add(targetDate);
          }
          
          next[module.moduleKey] = newSet;
        }
      });
      
      return next;
    });
  }, [modules]);
  
  /**
   * Set focus on a specific module (for adaptive expansion).
   */
  const focusModule = useCallback((moduleKey) => {
    setFocusedModule(moduleKey);
  }, []);
  
  // ==========================================================================
  // Computed Values
  // ==========================================================================
  
  /**
   * Check if a specific batch is selected.
   */
  const isBatchSelected = useCallback((moduleKey, batchDate) => {
    const moduleSet = selectedBatches[moduleKey];
    return moduleSet ? moduleSet.has(batchDate) : false;
  }, [selectedBatches]);
  
  /**
   * Check if any batch is selected.
   */
  const hasAnySelection = useMemo(() => {
    return Object.values(selectedBatches).some(set => set.size > 0);
  }, [selectedBatches]);
  
  /**
   * Get selection count for a module.
   */
  const getModuleSelectionCount = useCallback((moduleKey) => {
    const moduleSet = selectedBatches[moduleKey];
    return moduleSet ? moduleSet.size : 0;
  }, [selectedBatches]);
  
  /**
   * Get total selected batch count.
   */
  const totalSelectedBatches = useMemo(() => {
    return Object.values(selectedBatches).reduce((sum, set) => sum + set.size, 0);
  }, [selectedBatches]);
  
  /**
   * Get total selected case count.
   */
  const totalSelectedCases = useMemo(() => {
    let count = 0;
    
    Object.entries(selectedBatches).forEach(([moduleKey, batchSet]) => {
      const module = modules.find(m => m.moduleKey === moduleKey);
      if (module) {
        module.batches.forEach(batch => {
          if (batchSet.has(batch.date)) {
            count += batch.total_count;
          }
        });
      }
    });
    
    return count;
  }, [selectedBatches, modules]);
  
  /**
   * Get aggregated totals for selected batches.
   */
  const selectionTotals = useMemo(() => {
    const totals = {
      total: 0,
      auto_total: 0,
      auto_full: 0,
      auto_revisions: 0,
      manual_total: 0,
      manual_full: 0,
      // 8-category auto
      auto_cpt_match_picd_match_icds_match: 0,
      auto_cpt_match_picd_miss_icds_match: 0,
      auto_cpt_match_picd_match_icds_miss: 0,
      auto_cpt_match_picd_miss_icds_miss: 0,
      auto_cpt_miss_picd_match_icds_match: 0,
      auto_cpt_miss_picd_miss_icds_match: 0,
      auto_cpt_miss_picd_match_icds_miss: 0,
      auto_cpt_miss_picd_miss_icds_miss: 0,
      // 8-category manual
      manual_cpt_match_picd_match_icds_match: 0,
      manual_cpt_match_picd_miss_icds_match: 0,
      manual_cpt_match_picd_match_icds_miss: 0,
      manual_cpt_match_picd_miss_icds_miss: 0,
      manual_cpt_miss_picd_match_icds_match: 0,
      manual_cpt_miss_picd_miss_icds_match: 0,
      manual_cpt_miss_picd_match_icds_miss: 0,
      manual_cpt_miss_picd_miss_icds_miss: 0,
    };
    
    Object.entries(selectedBatches).forEach(([moduleKey, batchSet]) => {
      const module = modules.find(m => m.moduleKey === moduleKey);
      if (module) {
        module.batches.forEach(batch => {
          if (batchSet.has(batch.date)) {
            totals.total += batch.total_count || 0;
            totals.auto_total += batch.auto_total || 0;
            totals.auto_full += batch.auto_full || 0;
            totals.auto_revisions += batch.auto_revisions || 0;
            totals.manual_total += batch.manual_total || 0;
            totals.manual_full += batch.manual_full || 0;
            
            // 8-category breakdown
            Object.keys(totals).forEach(key => {
              if (key.startsWith('auto_cpt_') || key.startsWith('manual_cpt_')) {
                totals[key] += batch[key] || 0;
              }
            });
          }
        });
      }
    });
    
    // Compute percentages
    totals.autoPct = totals.total > 0 ? (totals.auto_total / totals.total) * 100 : 0;
    totals.manualPct = 100 - totals.autoPct;
    
    return totals;
  }, [selectedBatches, modules]);
  
  /**
   * Get selected batch dates for a specific module (for API calls).
   */
  const getSelectedDatesForModule = useCallback((moduleKey) => {
    const moduleSet = selectedBatches[moduleKey];
    return moduleSet ? Array.from(moduleSet) : [];
  }, [selectedBatches]);
  
  /**
   * Check if a module is "focused" (expanded).
   */
  const isModuleFocused = useCallback((moduleKey) => {
    return focusedModule === moduleKey;
  }, [focusedModule]);
  
  /**
   * Check if a module has any selections.
   */
  const moduleHasSelections = useCallback((moduleKey) => {
    const moduleSet = selectedBatches[moduleKey];
    return moduleSet ? moduleSet.size > 0 : false;
  }, [selectedBatches]);
  
  return {
    // State
    selectedBatches,
    focusedModule,
    
    // Handlers
    toggleBatch,
    toggleAllForModule,
    selectAll,
    selectNone,
    resetToLatest,
    selectDate,
    focusModule,
    
    // Queries
    isBatchSelected,
    hasAnySelection,
    getModuleSelectionCount,
    totalSelectedBatches,
    totalSelectedCases,
    selectionTotals,
    getSelectedDatesForModule,
    isModuleFocused,
    moduleHasSelections,
  };
}

export default useBatchSelection;

