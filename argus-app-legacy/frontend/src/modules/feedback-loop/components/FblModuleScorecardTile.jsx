/**
 * FBL Module Scorecard Tile
 * 
 * Displays a grid of scorecard cards showing FBL performance per module.
 * Each card shows automated vs manual breakdown and match quality metrics.
 * 
 * Subscribes to: Ingestion History (batch selection)
 * Publishes to: Codeset Explorer (drill-down events)
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react';
import { useModuleScorecard } from '../api/queries';
import { useFblFilters } from '../context/FblFilterContext';
import FblTileWrapper from './FblTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import ModuleScorecardGrid from './charts/ModuleScorecardGrid';
import { FBL_TILE_TYPES } from '../constants/tileRegistry';

const TILE_ID = 'fbl-module-scorecard';
const TILE_TYPE = FBL_TILE_TYPES.MODULE_SCORECARD;

export default function FblModuleScorecardTile({ 
  id = TILE_ID,
  onRemove,
  isEditMode,
}) {
  const [title, setTitle] = useState('Module Scorecard');
  
  // Context
  const { 
    globalFilters, 
    tileFilters,
    setFilter, 
    registerTile, 
    unregisterTile,
    getPublishersFor,
    getSubscribersFor,
  } = useFblFilters();
  
  // Get upstream filter (from Ingestion History)
  const upstreamFilter = useMemo(() => {
    const publishers = getPublishersFor(id);
    if (publishers.length === 0) return null;
    
    // Look for batch_selection filter from ingestion history
    for (const pubId of publishers) {
      const filter = tileFilters[pubId];
      if (filter?.type === 'batch_selection') {
        return filter;
      }
    }
    return null;
  }, [id, tileFilters, getPublishersFor]);
  
  // Fetch data
  const { data, isLoading, error } = useModuleScorecard({
    hs: globalFilters.hs,
    sl: globalFilters.sl,
    batch_date: globalFilters.batch_date,
  });
  
  // Register tile on mount
  useEffect(() => {
    registerTile(id, {
      type: TILE_TYPE,
      title,
      canPublish: true,
      canSubscribe: true,
    });
    return () => unregisterTile(id);
  }, [id, title, registerTile, unregisterTile]);
  
  // Filter data based on upstream selection
  const filteredData = useMemo(() => {
    if (!data?.data) return [];
    
    const rows = data.data;
    
    // If no upstream filter, return all
    if (!upstreamFilter?.modules) return rows;
    
    // Build a set of (module, date) pairs to include
    const allowedPairs = new Set();
    Object.entries(upstreamFilter.modules).forEach(([moduleKey, dates]) => {
      dates.forEach(date => {
        allowedPairs.add(`${moduleKey}__${date}`);
      });
    });
    
    // Filter rows
    return rows.filter(row => {
      const moduleKey = `${row.health_system_code}__${row.service_line}`;
      const pairKey = `${moduleKey}__${row._input_file_date}`;
      return allowedPairs.has(pairKey);
    });
  }, [data, upstreamFilter]);
  
  // Total case count (from filtered data)
  const totalCases = useMemo(() => {
    return filteredData.reduce((sum, row) => sum + (row.total_count || 0), 0);
  }, [filteredData]);
  
  // Input count (from upstream or all data)
  const inputCount = useMemo(() => {
    if (upstreamFilter?.caseCount) return upstreamFilter.caseCount;
    if (!data?.data) return 0;
    return data.data.reduce((sum, row) => sum + (row.total_count || 0), 0);
  }, [data, upstreamFilter]);
  
  // Handle drill-down
  const handleDrillDown = useCallback((drillInfo) => {
    // Get batch dates from upstream filter
    let batchDates = [];
    if (upstreamFilter?.modules) {
      const moduleKey = `${drillInfo.hs}__${drillInfo.sl}`;
      const moduleDates = upstreamFilter.modules[moduleKey];
      if (moduleDates) {
        batchDates = Array.isArray(moduleDates) ? moduleDates : [...moduleDates];
      }
    }

    // Publish drill event for downstream tiles (e.g., Codeset Explorer)
    setFilter(id, {
      type: 'scorecard_drill',
      ...drillInfo,
      batch_dates: batchDates,
    });
  }, [id, setFilter, upstreamFilter]);
  
  // Clear filter
  const handleClearFilter = useCallback(() => {
    setFilter(id, null);
  }, [id, setFilter]);
  
  // Connection names
  const publishers = getPublishersFor(id);
  const subscribers = getSubscribersFor(id);
  const upstreamName = publishers.length > 0 ? 'Ingestion History' : null;
  const downstreamName = subscribers.length > 0 ? 'Codeset Explorer' : null;
  
  // State for hover info
  const [hoverInfo, setHoverInfo] = useState(null);
  
  // Handle hover on drill segments
  const handleHover = useCallback((info) => {
    setHoverInfo(info);
  }, []);
  
  // Info bar content
  const infoBar = useMemo(() => {
    const baseStyle = {
      display: 'flex',
      alignItems: 'center',
      gap: '8px',
    };

    if (hoverInfo) {
      const { match_type, case_status } = hoverInfo;
      
      if (case_status === 'Manual' && match_type === 'full') {
        return (
          <div style={baseStyle}>
            <i className="bi bi-lightbulb-fill" style={{ color: '#28a745' }}></i>
            <span>
              <strong style={{ color: '#28a745' }}>Opportunity!</strong> Manual cases with full match could potentially be automated.
            </span>
          </div>
        );
      }
      
      if (match_type === 'miss') {
        return (
          <div style={baseStyle}>
            <i className="bi bi-exclamation-triangle-fill" style={{ color: '#942911' }}></i>
            <span>
              <strong style={{ color: '#942911' }}>Misses</strong> — CMX predictions did not match hospital submissions.
            </span>
          </div>
        );
      }
      
      if (match_type === 'partial') {
        return (
          <div style={baseStyle}>
            <i className="bi bi-arrow-left-right" style={{ color: '#7e57c2' }}></i>
            <span>
              <strong style={{ color: '#7e57c2' }}>Partial matches</strong> — some codes correct but not all.
            </span>
          </div>
        );
      }
    }
    
    // Default info bar
    return (
      <div style={{ ...baseStyle, color: '#666' }}>
        <i className="bi bi-info-circle"></i>
        <span>
          Click on segments to drill down. 
          <strong style={{ color: '#28a745', marginLeft: '4px' }}>Manual Full Matches</strong> = automation opportunities.
        </span>
      </div>
    );
  }, [hoverInfo]);
  
  return (
    <FblTileWrapper
      id={id}
      title={title}
      icon="bi-card-checklist"
      tileType={TILE_TYPE}
      onRemove={onRemove}
      onTitleChange={setTitle}
      isEditMode={isEditMode}
      accent="purple"
      badge={
        <DataFlowBadge
          inputCount={inputCount}
          outputCount={totalCases !== inputCount ? totalCases : null}
          upstreamName={upstreamName}
          downstreamName={downstreamName}
          tileName={title}
          onClearOut={handleClearFilter}
          isLoading={isLoading}
        />
      }
    >
      <div style={{ height: '100%', display: 'flex', flexDirection: 'column' }}>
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
        
        {/* Grid */}
        {!isLoading && !error && (
          <div className="flex-grow-1" style={{ minHeight: 0, overflowY: 'auto' }}>
            <ModuleScorecardGrid
              data={filteredData}
              onDrillDown={handleDrillDown}
              onHover={handleHover}
            />
          </div>
        )}
        
        {/* Info Bar Footer */}
        <div style={{
          height: '32px',
          background: '#f8f9fa',
          borderTop: '1px solid #e9ecef',
          display: 'flex',
          alignItems: 'center',
          padding: '0 12px',
          fontSize: '11px',
          fontFamily: 'Inter, sans-serif',
          color: '#495057',
          flexShrink: 0,
          gap: '8px',
        }}>
          {infoBar}
        </div>
      </div>
    </FblTileWrapper>
  );
}

