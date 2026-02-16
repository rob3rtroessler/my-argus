/**
 * FBL Ingestion History Tile
 * 
 * Displays a chain-timeline visualization of batch ingestions.
 * Each module (HS + SL) shows as a horizontal chain of connected circles.
 * Circle size represents batch volume. Selection state is tracked per-batch.
 * 
 * Features:
 *   - Day / Week / Month aggregation modes
 *   - Multi-select batches per module
 *   - Real-time summary panel with volume and match stats
 *   - Hover effects with chain highlighting
 *   - Time indicator following cursor
 *   - Bottom panel with aggregated selection stats
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react';
import { useIngestionHistory } from '../api/queries';
import { useFblFilters } from '../context/FblFilterContext';
import FblTileWrapper from './FblTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import IngestionChainVis from './charts/IngestionChainVis';
import { FBL_TILE_TYPES } from '../constants/tileRegistry';
import { parseLocalDate } from '../utils/dateUtils';

const TILE_ID = 'fbl-ingestion-history';
const TILE_TYPE = FBL_TILE_TYPES.INGESTION_HISTORY;

export default function FblIngestionHistoryTile({ 
  id = TILE_ID,
  onRemove,
  onRename,
  isEditMode,
}) {
  const [title, setTitle] = useState('Ingestion Summary');
  const [mode, setMode] = useState('day'); // 'month' | 'week' | 'day'
  
  // Selection state: { [moduleKey]: Set<batchDate> }
  const [selectedBatches, setSelectedBatches] = useState({});
  
  // Info bar hint (shown when hovering over header buttons)
  const [buttonHint, setButtonHint] = useState(null);
  
  // Context
  const { 
    globalFilters, 
    setFilter, 
    registerTile, 
    unregisterTile,
    getSubscribersFor,
  } = useFblFilters();
  
  // Fetch data
  const { data, isLoading, error } = useIngestionHistory({
    hs: globalFilters.hs,
    sl: globalFilters.sl,
    ifd_start: globalFilters.ifd_start,
    ifd_end: globalFilters.ifd_end,
  });
  
  // Register tile on mount
  useEffect(() => {
    registerTile(id, {
      type: TILE_TYPE,
      title,
      canPublish: true,
      canSubscribe: false,
    });
    return () => unregisterTile(id);
  }, [id, title, registerTile, unregisterTile]);
  
  // Process data into chain format
  // Data structure from gold_fbl_batch_detail:
  // Each row: { health_system_code, service_line, _input_file_date, case_status, total_count, ...8 match columns }
  // case_status = "Automated" | "Manual"
  // Match columns: cpt_[match/miss]_picd_[match/miss]_icds_[match/miss]_count
  const processedData = useMemo(() => {
    if (!data?.data) return [];
    
    const rows = data.data;
    
    // Group by module, then by date, aggregating auto/manual rows
    const byModule = new Map();
    
    rows.forEach(row => {
      const moduleKey = `${row.health_system_code}__${row.service_line}`;
      const dateKey = row._input_file_date;
      const isAuto = String(row.case_status || '').toLowerCase() === 'automated';
      
      // Extract counts from the 8 match categories
      const total = row.total_count || 0;
      const fullMatch = row.cpt_match_picd_match_icds_match_count || 0;
      
      // Partial = categories 2-7 (anything correct but not everything)
      const partial = (row.cpt_match_picd_miss_icds_match_count || 0) +
                      (row.cpt_match_picd_match_icds_miss_count || 0) +
                      (row.cpt_match_picd_miss_icds_miss_count || 0) +
                      (row.cpt_miss_picd_match_icds_match_count || 0) +
                      (row.cpt_miss_picd_miss_icds_match_count || 0) +
                      (row.cpt_miss_picd_match_icds_miss_count || 0);
      
      const miss = row.cpt_miss_picd_miss_icds_miss_count || 0;
      
      if (!byModule.has(moduleKey)) {
        byModule.set(moduleKey, {
          module: moduleKey,
          hs: row.health_system_code,
          sl: row.service_line,
          byDate: new Map(),
        });
      }
      
      const moduleData = byModule.get(moduleKey);
      
      if (!moduleData.byDate.has(dateKey)) {
        moduleData.byDate.set(dateKey, {
          date: dateKey,
          total_count: 0,
          // Auto breakdown (summary)
          auto_total: 0,
          auto_full: 0,
          auto_partial: 0,
          auto_miss: 0,
          auto_revisions: 0, // Sum of all non-perfect matches
          // Manual breakdown (summary)
          manual_total: 0,
          manual_full: 0,
          manual_partial: 0,
          manual_miss: 0,
          // Auto 8-category breakdown (for fingerprint)
          auto_cpt_match_picd_match_icds_match: 0,
          auto_cpt_match_picd_miss_icds_match: 0,
          auto_cpt_match_picd_match_icds_miss: 0,
          auto_cpt_match_picd_miss_icds_miss: 0,
          auto_cpt_miss_picd_match_icds_match: 0,
          auto_cpt_miss_picd_miss_icds_match: 0,
          auto_cpt_miss_picd_match_icds_miss: 0,
          auto_cpt_miss_picd_miss_icds_miss: 0,
          // Manual 8-category breakdown (for fingerprint)
          manual_cpt_match_picd_match_icds_match: 0,
          manual_cpt_match_picd_miss_icds_match: 0,
          manual_cpt_match_picd_match_icds_miss: 0,
          manual_cpt_match_picd_miss_icds_miss: 0,
          manual_cpt_miss_picd_match_icds_match: 0,
          manual_cpt_miss_picd_miss_icds_match: 0,
          manual_cpt_miss_picd_match_icds_miss: 0,
          manual_cpt_miss_picd_miss_icds_miss: 0,
        });
      }
      
      const batch = moduleData.byDate.get(dateKey);
      batch.total_count += total;
      
      if (isAuto) {
        batch.auto_total += total;
        batch.auto_full += fullMatch;
        batch.auto_partial += partial;
        batch.auto_miss += miss;
        batch.auto_revisions += partial + miss; // All non-perfect matches
        // Store individual 8-category counts for fingerprint
        batch.auto_cpt_match_picd_match_icds_match += row.cpt_match_picd_match_icds_match_count || 0;
        batch.auto_cpt_match_picd_miss_icds_match += row.cpt_match_picd_miss_icds_match_count || 0;
        batch.auto_cpt_match_picd_match_icds_miss += row.cpt_match_picd_match_icds_miss_count || 0;
        batch.auto_cpt_match_picd_miss_icds_miss += row.cpt_match_picd_miss_icds_miss_count || 0;
        batch.auto_cpt_miss_picd_match_icds_match += row.cpt_miss_picd_match_icds_match_count || 0;
        batch.auto_cpt_miss_picd_miss_icds_match += row.cpt_miss_picd_miss_icds_match_count || 0;
        batch.auto_cpt_miss_picd_match_icds_miss += row.cpt_miss_picd_match_icds_miss_count || 0;
        batch.auto_cpt_miss_picd_miss_icds_miss += row.cpt_miss_picd_miss_icds_miss_count || 0;
      } else {
        batch.manual_total += total;
        batch.manual_full += fullMatch;
        batch.manual_partial += partial;
        batch.manual_miss += miss;
        // Store individual 8-category counts for fingerprint
        batch.manual_cpt_match_picd_match_icds_match += row.cpt_match_picd_match_icds_match_count || 0;
        batch.manual_cpt_match_picd_miss_icds_match += row.cpt_match_picd_miss_icds_match_count || 0;
        batch.manual_cpt_match_picd_match_icds_miss += row.cpt_match_picd_match_icds_miss_count || 0;
        batch.manual_cpt_match_picd_miss_icds_miss += row.cpt_match_picd_miss_icds_miss_count || 0;
        batch.manual_cpt_miss_picd_match_icds_match += row.cpt_miss_picd_match_icds_match_count || 0;
        batch.manual_cpt_miss_picd_miss_icds_match += row.cpt_miss_picd_miss_icds_match_count || 0;
        batch.manual_cpt_miss_picd_match_icds_miss += row.cpt_miss_picd_match_icds_miss_count || 0;
        batch.manual_cpt_miss_picd_miss_icds_miss += row.cpt_miss_picd_miss_icds_miss_count || 0;
      }
    });
    
    // Convert to array format with batches
    const result = Array.from(byModule.values()).map(mod => ({
      module: mod.module,
      hs: mod.hs,
      sl: mod.sl,
      batches: Array.from(mod.byDate.values()).map(b => ({
        ...b,
        batchDate: parseLocalDate(b.date),
        // Calculate auto count and percentage for display
        auto_count: b.auto_total,
        auto_pct: b.total_count > 0 ? (b.auto_total / b.total_count) * 100 : 0,
      })).sort((a, b) => parseLocalDate(a.date) - parseLocalDate(b.date)),
    }));
    
    return result;
  }, [data]);
  
  // Initialize selection with latest batch per module when data first loads
  useEffect(() => {
    if (processedData.length > 0 && Object.keys(selectedBatches).length === 0) {
      const latest = {};
      processedData.forEach(module => {
        if (module.batches.length > 0) {
          // Sort by date descending and pick the latest
          const sorted = [...module.batches].sort((a, b) => 
            parseLocalDate(b.date) - parseLocalDate(a.date)
          );
          latest[module.module] = new Set([sorted[0].date]);
        }
      });
      setSelectedBatches(latest);
    }
  }, [processedData]); // Only run when processedData changes
  
  // Total case count (before selection)
  const totalCases = useMemo(() => {
    return processedData.reduce((sum, mod) => 
      sum + mod.batches.reduce((s, b) => s + b.total_count, 0), 0
    );
  }, [processedData]);
  
  // Selected case count (after selection)
  // Returns 0 when nothing is selected (Select None = 0 cases)
  const selectedCases = useMemo(() => {
    let count = 0;
    
    Object.entries(selectedBatches).forEach(([moduleKey, batchSet]) => {
      const module = processedData.find(m => m.module === moduleKey);
      if (module) {
        module.batches.forEach(batch => {
          if (batchSet.has(batch.date)) {
            count += batch.total_count;
          }
        });
      }
    });
    
    return count;
  }, [selectedBatches, processedData]);
  
  // Has active selection?
  const hasSelection = useMemo(() => {
    return Object.values(selectedBatches).some(set => set.size > 0);
  }, [selectedBatches]);
  
  // Publish filter when selection changes
  useEffect(() => {
    if (hasSelection) {
      // Build filter object
      const filter = {
        type: 'batch_selection',
        modules: {},
        caseCount: selectedCases,
      };
      
      Object.entries(selectedBatches).forEach(([moduleKey, batchSet]) => {
        if (batchSet.size > 0) {
          filter.modules[moduleKey] = Array.from(batchSet);
        }
      });
      
      setFilter(id, filter);
    } else {
      setFilter(id, null);
    }
  }, [selectedBatches, hasSelection, selectedCases, id, setFilter]);
  
  // Handle batch toggle
  const handleBatchToggle = useCallback((moduleKey, batchDate) => {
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
  }, []);
  
  // Handle select all for a module
  const handleSelectAllModule = useCallback((moduleKey) => {
    setSelectedBatches(prev => {
      const module = processedData.find(m => m.module === moduleKey);
      if (!module) return prev;
      
      const currentSet = prev[moduleKey] || new Set();
      const allDates = module.batches.map(b => b.date);
      
      // If all already selected, clear; otherwise select all
      if (allDates.every(d => currentSet.has(d))) {
        return { ...prev, [moduleKey]: new Set() };
      } else {
        return { ...prev, [moduleKey]: new Set(allDates) };
      }
    });
  }, [processedData]);
  
  // Handle clear selection
  const handleClearSelection = useCallback(() => {
    setSelectedBatches({});
  }, []);
  
  // Handle select all batches
  const handleSelectAll = useCallback(() => {
    const allSelected = {};
    processedData.forEach(module => {
      allSelected[module.module] = new Set(module.batches.map(b => b.date));
    });
    setSelectedBatches(allSelected);
  }, [processedData]);
  
  // Handle reset to latest (default state)
  const handleResetToLatest = useCallback(() => {
    const latest = {};
    processedData.forEach(module => {
      if (module.batches.length > 0) {
        // Find latest batch
        const sorted = [...module.batches].sort((a, b) => 
          parseLocalDate(b.date) - parseLocalDate(a.date)
        );
        latest[module.module] = new Set([sorted[0].date]);
      }
    });
    setSelectedBatches(latest);
  }, [processedData]);
  
  // Get subscribers for connection display
  const subscribers = getSubscribersFor(id);
  const downstreamName = subscribers.length > 0 ? 'Codeset Explorer' : null;

  // Handle cell click from breakdown columns or fingerprint bars
  const handleCellClick = useCallback((cellData) => {
    // cellData: { hs, sl, batch_dates, case_status, match_type, match_category, sort_by, labelsetCount }
    const { hs, sl, batch_dates, case_status, match_type, match_category, sort_by, labelsetCount } = cellData;
    
    // Get all selected batch dates for this HS/SL if batch_dates is null
    let dates = batch_dates;
    if (!dates) {
      const moduleKey = `${hs}__${sl}`;
      const module = processedData.find(m => m.module === moduleKey);
      if (module) {
        dates = module.batches.map(b => b.date);
      }
    }
    
    // Publish filter for downstream tiles (Codeset Explorer)
    setFilter(id, {
      type: 'ingestion_drill',
      hs,
      sl,
      batch_dates: dates || [],
      // For sorting priority in Codeset Explorer
      case_status: case_status || null,
      match_type: match_type || null,
      // For fingerprint clicks: filters to only labelsets with cases in this pattern
      match_category: match_category || null,
      sort_by: sort_by || 'total_count',
      // For DataFlowBadge: number of unique labelsets being sent
      caseCount: labelsetCount || selectedCases,
    });
  }, [id, setFilter, processedData, selectedCases]);
  
  // Header controls following coding quality best practices
  const headerControls = (
    <>
      {/* Aggregation Mode Toggle - segmented button style */}
      <div className="btn-group btn-group-sm" role="group">
        {['day', 'week', 'month'].map(m => (
          <button 
            key={m}
            type="button"
            className={`btn ${mode === m ? 'btn-primary' : 'btn-outline-secondary'}`}
            style={{ fontSize: '11px', padding: '2px 8px' }}
            onClick={() => setMode(m)}
            onMouseEnter={() => setButtonHint(`Aggregate by ${m}`)}
            onMouseLeave={() => setButtonHint(null)}
          >
            {m.charAt(0).toUpperCase() + m.slice(1)}
          </button>
        ))}
      </div>
      
      {/* Selection Controls - using btn-icon-border like gear icon */}
      <button 
        className="btn-icon-border"
        onClick={handleResetToLatest}
        onMouseEnter={() => setButtonHint('Reset — select only the latest batch per module')}
        onMouseLeave={() => setButtonHint(null)}
        title="Reset to latest"
      >
        <i className="bi bi-clock-history"></i>
      </button>
      <button 
        className="btn-icon-border"
        onClick={handleSelectAll}
        onMouseEnter={() => setButtonHint('Select all batches')}
        onMouseLeave={() => setButtonHint(null)}
        title="Select all"
      >
        <i className="bi bi-check2-all"></i>
      </button>
      <button 
        className="btn-icon-border"
        onClick={handleClearSelection}
        onMouseEnter={() => setButtonHint('Select none — clear all selections (0 cases)')}
        onMouseLeave={() => setButtonHint(null)}
        title="Select none"
      >
        <i className="bi bi-x-lg"></i>
      </button>
    </>
  );
  
  return (
    <FblTileWrapper
      id={id}
      title={title}
      icon="bi-arrow-repeat"
      tileType={TILE_TYPE}
      onRemove={onRemove}
      onTitleChange={setTitle}
      isEditMode={isEditMode}
      accent="purple"
      badge={
        <DataFlowBadge
          inputCount={totalCases}
          outputCount={hasSelection ? selectedCases : null}
          upstreamName={null}
          downstreamName={downstreamName}
          tileName={title}
          onClearOut={handleClearSelection}
          isLoading={isLoading}
        />
      }
      actions={headerControls}
    >
      <div className="fbl-ingestion-tile" style={{ height: '100%', display: 'flex', flexDirection: 'column' }}>
        {/* Loading State */}
        {isLoading && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="spinner-border text-secondary" role="status">
              <span className="visually-hidden">Loading...</span>
            </div>
          </div>
        )}
        
        {/* Error State */}
        {error && !isLoading && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="text-danger text-center">
              <i className="bi bi-exclamation-triangle fs-4"></i>
              <div className="mt-2">{error.message || 'Failed to load data'}</div>
            </div>
          </div>
        )}
        
        {/* Empty State */}
        {!isLoading && !error && processedData.length === 0 && (
          <div className="d-flex align-items-center justify-content-center flex-grow-1">
            <div className="text-muted text-center">
              <i className="bi bi-inbox fs-4"></i>
              <div className="mt-2">No ingestion data available</div>
            </div>
          </div>
        )}
        
        {/* Chain Visualization */}
        {!isLoading && !error && processedData.length > 0 && (
          <div className="flex-grow-1" style={{ minHeight: 0, overflow: 'hidden' }}>
            <IngestionChainVis
              data={processedData}
              mode={mode}
              selectedBatches={selectedBatches}
              onBatchToggle={handleBatchToggle}
              onSelectAllModule={handleSelectAllModule}
              onSelectionChange={(batches) => setSelectedBatches(batches)}
              onCellClick={handleCellClick}
              externalHint={buttonHint}
            />
          </div>
        )}
      </div>
    </FblTileWrapper>
  );
}
