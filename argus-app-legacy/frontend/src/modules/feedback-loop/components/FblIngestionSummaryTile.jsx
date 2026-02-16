/**
 * FBL Ingestion Summary Tile
 * 
 * A professional, React-native table for displaying ingestion batch data.
 * Uses CSS Grid for precise alignment and embeds minimal D3 for timeline viz.
 * 
 * Design principles:
 * - React-first architecture
 * - CSS Grid for layout (no D3 for table structure)
 * - Subtle, elegant styling
 * - Highly functional interactions
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react';
import { useIngestionHistory } from '../api/queries';
import { useFblFilters } from '../context/FblFilterContext';
import FblTileWrapper from './FblTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import IngestionTable from './ingestion-summary/IngestionTable';
import { FBL_TILE_TYPES } from '../constants/tileRegistry';
import './ingestion-summary/ingestion-summary.css';

const TILE_ID = 'fbl-ingestion-summary';
const TILE_TYPE = FBL_TILE_TYPES.INGESTION_HISTORY;

export default function FblIngestionSummaryTile({ 
  id = TILE_ID,
  onRemove,
  isEditMode,
}) {
  const [title, setTitle] = useState('Ingestion & Summary');
  const [mode, setMode] = useState('day'); // 'month' | 'week' | 'day'
  const [selectedBatches, setSelectedBatches] = useState({});
  const [hoverInfo, setHoverInfo] = useState(null);
  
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
  
  // Process raw data into module-grouped format
  const processedData = useMemo(() => {
    if (!data?.data) return [];
    
    const rows = data.data;
    const byModule = new Map();
    
    rows.forEach(row => {
      const moduleKey = `${row.health_system_code}__${row.service_line}`;
      const dateKey = row._input_file_date;
      const isAuto = String(row.case_status || '').toLowerCase() === 'automated';
      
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
          batchDate: new Date(dateKey),
          total_count: 0,
          auto_total: 0, auto_full: 0, auto_partial: 0, auto_miss: 0,
          manual_total: 0, manual_full: 0, manual_partial: 0, manual_miss: 0,
        });
      }
      
      const batch = moduleData.byDate.get(dateKey);
      
      // Sum all match categories
      const fullMatch = row.cpt_match_picd_match_icds_match_count || 0;
      const partialMatch = (row.cpt_match_picd_miss_icds_match_count || 0) +
                          (row.cpt_match_picd_match_icds_miss_count || 0) +
                          (row.cpt_match_picd_miss_icds_miss_count || 0) +
                          (row.cpt_miss_picd_match_icds_match_count || 0) +
                          (row.cpt_miss_picd_miss_icds_match_count || 0) +
                          (row.cpt_miss_picd_match_icds_miss_count || 0);
      const miss = row.cpt_miss_picd_miss_icds_miss_count || 0;
      const total = fullMatch + partialMatch + miss;
      
      batch.total_count += total;
      
      if (isAuto) {
        batch.auto_total += total;
        batch.auto_full += fullMatch;
        batch.auto_partial += partialMatch;
        batch.auto_miss += miss;
      } else {
        batch.manual_total += total;
        batch.manual_full += fullMatch;
        batch.manual_partial += partialMatch;
        batch.manual_miss += miss;
      }
    });
    
    // Convert to array format
    const result = Array.from(byModule.values()).map(mod => ({
      module: mod.module,
      hs: mod.hs,
      sl: mod.sl,
      batches: Array.from(mod.byDate.values())
        .sort((a, b) => a.batchDate - b.batchDate),
    }));
    
    // Sort modules alphabetically
    result.sort((a, b) => a.module.localeCompare(b.module));
    
    return result;
  }, [data]);
  
  // Initialize selection to latest batch per module
  useEffect(() => {
    if (processedData.length > 0 && Object.keys(selectedBatches).length === 0) {
      const latest = {};
      processedData.forEach(mod => {
        if (mod.batches.length > 0) {
          const lastBatch = mod.batches[mod.batches.length - 1];
          latest[mod.module] = new Set([lastBatch.date]);
        }
      });
      setSelectedBatches(latest);
    }
  }, [processedData]);
  
  // Calculate totals
  const { totalCases, selectedCases } = useMemo(() => {
    let total = 0;
    let selected = 0;
    
    processedData.forEach(mod => {
      const selectedSet = selectedBatches[mod.module] || new Set();
      mod.batches.forEach(batch => {
        total += batch.total_count;
        if (selectedSet.has(batch.date)) {
          selected += batch.total_count;
        }
      });
    });
    
    return { totalCases: total, selectedCases: selected };
  }, [processedData, selectedBatches]);
  
  const hasSelection = useMemo(() => {
    return Object.values(selectedBatches).some(set => set.size > 0);
  }, [selectedBatches]);
  
  // Handlers
  const handleBatchToggle = useCallback((moduleKey, date) => {
    setSelectedBatches(prev => {
      const current = prev[moduleKey] || new Set();
      const next = new Set(current);
      if (next.has(date)) {
        next.delete(date);
      } else {
        next.add(date);
      }
      return { ...prev, [moduleKey]: next };
    });
  }, []);
  
  const handleResetToLatest = useCallback(() => {
    const latest = {};
    processedData.forEach(mod => {
      if (mod.batches.length > 0) {
        const lastBatch = mod.batches[mod.batches.length - 1];
        latest[mod.module] = new Set([lastBatch.date]);
      }
    });
    setSelectedBatches(latest);
  }, [processedData]);
  
  const handleSelectAll = useCallback(() => {
    const all = {};
    processedData.forEach(mod => {
      all[mod.module] = new Set(mod.batches.map(b => b.date));
    });
    setSelectedBatches(all);
  }, [processedData]);
  
  const handleClearSelection = useCallback(() => {
    setSelectedBatches({});
  }, []);
  
  const handleCellClick = useCallback((params) => {
    const { hs, sl, case_status, match_type, sort_by } = params;
    
    // Get selected batch dates for this module
    const moduleKey = `${hs}__${sl}`;
    const selectedSet = selectedBatches[moduleKey] || new Set();
    const batchDates = selectedSet.size > 0 
      ? Array.from(selectedSet)
      : processedData.find(m => m.module === moduleKey)?.batches.map(b => b.date) || [];
    
    setFilter(id, {
      hs: [hs],
      sl: [sl],
      batch_dates: batchDates,
      case_status: case_status || null,
      match_type: match_type || null,
      sort_by: sort_by || 'total_count',
      caseCount: selectedCases,
    });
  }, [id, setFilter, selectedBatches, processedData, selectedCases]);
  
  // Header controls
  const headerControls = (
    <>
      {/* Mode Toggle */}
      <div className="btn-group btn-group-sm" role="group">
        {['day', 'week', 'month'].map(m => (
          <button 
            key={m}
            type="button"
            className={`btn ${mode === m ? 'btn-primary' : 'btn-outline-secondary'}`}
            style={{ fontSize: '11px', padding: '2px 8px' }}
            onClick={() => setMode(m)}
          >
            {m.charAt(0).toUpperCase() + m.slice(1)}
          </button>
        ))}
      </div>
      
      {/* Selection Controls */}
      <button 
        className="btn-icon-border"
        onClick={handleResetToLatest}
        title="Reset to latest batch"
      >
        <i className="bi bi-clock-history"></i>
      </button>
      <button 
        className="btn-icon-border"
        onClick={handleSelectAll}
        title="Select all batches"
      >
        <i className="bi bi-check2-all"></i>
      </button>
      <button 
        className="btn-icon-border"
        onClick={handleClearSelection}
        title="Clear selection"
      >
        <i className="bi bi-x-lg"></i>
      </button>
    </>
  );
  
  return (
    <FblTileWrapper
      id={id}
      title={title}
      tileType={TILE_TYPE}
      onRemove={onRemove}
      onTitleChange={setTitle}
      isEditMode={isEditMode}
      accent="purple"
      badge={
        <DataFlowBadge
          inCount={totalCases}
          outCount={selectedCases}
          hasUpstream={false}
          hasDownstream={getSubscribersFor(id).length > 0}
          upstreamName=""
          tileName={title}
          onClearOut={hasSelection ? handleClearSelection : null}
          isLoading={isLoading}
        />
      }
      actions={headerControls}
    >
      <div className="fbl-ingestion-summary">
        {/* Loading State */}
        {isLoading && (
          <div className="loading-state">
            <div className="spinner-border spinner-border-sm text-secondary" role="status">
              <span className="visually-hidden">Loading...</span>
            </div>
          </div>
        )}
        
        {/* Error State */}
        {error && !isLoading && (
          <div className="error-state">
            <i className="bi bi-exclamation-triangle"></i>
            <span>{error.message || 'Failed to load data'}</span>
          </div>
        )}
        
        {/* Empty State */}
        {!isLoading && !error && processedData.length === 0 && (
          <div className="empty-state">
            <i className="bi bi-inbox"></i>
            <span>No ingestion data available</span>
          </div>
        )}
        
        {/* Data Table */}
        {!isLoading && !error && processedData.length > 0 && (
          <>
            <IngestionTable
              data={processedData}
              selectedBatches={selectedBatches}
              onBatchToggle={handleBatchToggle}
              onCellClick={handleCellClick}
              onHover={setHoverInfo}
            />
            
            {/* Info Bar */}
            <div className="info-bar">
              {hoverInfo ? (
                <span className="info-text">{hoverInfo}</span>
              ) : (
                <span className="info-hint">
                  Click circles to select batches · Click numbers to explore codesets
                </span>
              )}
            </div>
          </>
        )}
      </div>
    </FblTileWrapper>
  );
}

