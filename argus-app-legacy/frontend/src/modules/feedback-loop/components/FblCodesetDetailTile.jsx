/**
 * FblCodesetDetailTile
 * 
 * Shows CMX prediction breakdown for a selected codeset from the Explorer.
 * Displays what the ML model predicted vs what hospital submitted.
 * 
 * Subscribes to: Codeset Explorer (codeset selection)
 * Publishes to: Nothing (sink tile)
 */
import React, { useState, useEffect, useMemo, useCallback } from 'react';
import { useCodesetDetail } from '../api/queries';
import { useFblFilters } from '../context/FblFilterContext';
import FblTileWrapper from './FblTileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import CodesetDetailView from './charts/CodesetDetailView';
import { FBL_TILE_TYPES, FBL_TILE_CAPABILITIES } from '../constants/tileRegistry';

const TILE_ID = 'fbl-codeset-detail';
const TILE_TYPE = FBL_TILE_TYPES.CODESET_DETAIL;

export default function FblCodesetDetailTile({
  id = TILE_ID,
  onRemove,
  onRename,
  isEditMode,
}) {
  const [title, setTitle] = useState(FBL_TILE_CAPABILITIES[TILE_TYPE].label);
  const [hoverInfo, setHoverInfo] = useState(null);

  // Context
  const { 
    tileFilters,
    registerTile, 
    unregisterTile,
    getPublishersFor,
  } = useFblFilters();

  // Get upstream filter (from Codeset Explorer)
  const upstreamFilter = useMemo(() => {
    const publishers = getPublishersFor(id);
    if (publishers.length === 0) return null;
    
    // Look for codeset_drill filter from Explorer
    for (const pubId of publishers) {
      const filter = tileFilters[pubId];
      if (filter?.type === 'codeset_drill') {
        return filter;
      }
    }
    return null;
  }, [id, tileFilters, getPublishersFor]);

  // Determine if we have the required data to fetch
  const canFetch = useMemo(() => {
    if (!upstreamFilter) return false;
    const { hs, sl, fbl_procedures, fbl_diagnoses, batch_dates } = upstreamFilter;
    return Boolean(hs && sl && fbl_procedures && fbl_diagnoses && batch_dates?.length > 0);
  }, [upstreamFilter]);

  // Build query params - map Explorer's field names to API's expected names
  const queryParams = useMemo(() => {
    if (!canFetch || !upstreamFilter) return {};
    return {
      hs: upstreamFilter.hs,
      sl: upstreamFilter.sl,
      cpt: upstreamFilter.fbl_procedures,        // Explorer calls it fbl_procedures
      icd: upstreamFilter.fbl_diagnoses,          // Explorer calls it fbl_diagnoses
      batch_dates: upstreamFilter.batch_dates,    // All selected batch dates
      case_status: upstreamFilter.case_status || 'Manual',
    };
  }, [canFetch, upstreamFilter]);

  // Fetch data
  const { data, isLoading, error } = useCodesetDetail(queryParams, {
    enabled: canFetch,
  });

  // Process data
  const rawCases = useMemo(() => {
    if (!data?.data) return [];
    return data.data;
  }, [data]);

  // FBL codeset for comparison (what the hospital submitted)
  const fblCodeset = useMemo(() => {
    if (!upstreamFilter) return null;
    return {
      cpt: upstreamFilter.fbl_procedures,
      icd: upstreamFilter.fbl_diagnoses,
    };
  }, [upstreamFilter]);

  // Extract automation category from upstream filter or first case
  const automationCategory = useMemo(() => {
    // Try from upstream filter first
    if (upstreamFilter?.automation_category) {
      return upstreamFilter.automation_category;
    }
    // Fall back to first case
    if (rawCases?.[0]?.automation_category) {
      return rawCases[0].automation_category;
    }
    return null;
  }, [upstreamFilter, rawCases]);

  // Register tile
  useEffect(() => {
    registerTile(id, TILE_TYPE, { label: title });
    return () => unregisterTile(id);
  }, [id, registerTile, unregisterTile, title]);

  // Connection info
  const publishers = getPublishersFor(id);
  const upstreamName = publishers.length > 0 ? 'Codeset Explorer' : null;

  // Handle hover info from the view (string messages)
  const handleHoverInfo = useCallback((info) => {
    setHoverInfo(info);
  }, []);

  // Info bar content
  const infoBarContent = useMemo(() => {
    // If we have hover info from the view, show it
    if (hoverInfo) {
      return hoverInfo;
    }

    if (!canFetch) {
      return (
        <>
          <i className="bi bi-arrow-up-circle me-1"></i>
          Select a codeset row in the Explorer to see what CMX predicted
        </>
      );
    }

    if (fblCodeset) {
      return 'Hover over rows, donuts, or sparklines for details';
    }

    return 'Select a codeset to analyze CMX predictions';
  }, [hoverInfo, canFetch, fblCodeset]);

  // Render waiting state
  const renderWaitingState = () => (
    <div style={{
      display: 'flex',
      flexDirection: 'column',
      alignItems: 'center',
      justifyContent: 'center',
      height: '100%',
      color: '#888',
      textAlign: 'center',
      padding: '20px',
    }}>
      <i className="bi bi-hand-index" style={{ fontSize: '32px', marginBottom: '12px', opacity: 0.4 }}></i>
      <div style={{ fontSize: '14px', fontWeight: 500, marginBottom: '4px' }}>
        Waiting for Codeset Selection
      </div>
      <div style={{ fontSize: '12px', color: '#aaa' }}>
        Click on a row in the Codeset Explorer to see prediction analysis
      </div>
    </div>
  );

  // Render loading state
  const renderLoading = () => (
    <div style={{
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'center',
      height: '100%',
      color: '#888',
    }}>
      <div className="spinner-border spinner-border-sm me-2" role="status"></div>
      Loading prediction details…
    </div>
  );

  // Render error state
  const renderError = () => (
    <div style={{
      display: 'flex',
      flexDirection: 'column',
      alignItems: 'center',
      justifyContent: 'center',
      height: '100%',
      color: '#dc3545',
      textAlign: 'center',
      padding: '20px',
    }}>
      <i className="bi bi-exclamation-triangle" style={{ fontSize: '24px', marginBottom: '8px' }}></i>
      <div style={{ fontSize: '13px' }}>
        {error?.message || 'Failed to load prediction data'}
      </div>
    </div>
  );

  return (
    <FblTileWrapper
      id={id}
      title={title}
      icon="bi-diagram-3"
      tileType={TILE_TYPE}
      accent="purple"
      onRemove={onRemove}
      onTitleChange={setTitle}
      isEditMode={isEditMode}
      badge={
        <DataFlowBadge
          inputCount={canFetch ? rawCases.length : 0}
          outputCount={null}
          upstreamName={upstreamName}
          downstreamName={null}
          tileName={title}
          isLoading={isLoading}
        />
      }
    >
      <div style={{ height: '100%', display: 'flex', flexDirection: 'column' }}>
        <div style={{ flex: 1, minHeight: 0, overflow: 'hidden' }}>
          {!canFetch && renderWaitingState()}
          {canFetch && isLoading && renderLoading()}
          {canFetch && error && renderError()}
          {canFetch && !isLoading && !error && (
            <CodesetDetailView
              data={rawCases}
              fblCodeset={fblCodeset}
              healthSystem={upstreamFilter?.hs}
              serviceLine={upstreamFilter?.sl}
              automationCategory={automationCategory}
              onHoverInfo={handleHoverInfo}
            />
          )}
        </div>
        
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
          {infoBarContent}
        </div>
      </div>
    </FblTileWrapper>
  );
}

