import React, { useState, useMemo, forwardRef } from 'react';
import { Dropdown, Spinner } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';

// Components
import ScatterChart from './charts/ScatterChart';
import ExplorerSettings from './explorer/ExplorerSettings';

// Hooks & Context
import { useCodingQualitySummary } from '../api/queries';
import { useCaseFilters } from '../context/CaseFilterContext';
import { TILE_TYPES } from '../constants/tileRegistry';
import { EXPLORER_FIELDS } from '../constants/schema';

const DEFAULT_CONFIG = {
  xField: 'overall_final_category',
  yField: 'total_new_score',
  colorField: 'overall_final_category',
  sizeField: 'count',
  aggregation: { enabled: true }
};

const ExplorerTile = forwardRef(({ style, className, id, title = "Explorer", isEditMode, onRemove, onTitleChange, onConfigChange, config: externalConfig, cases: externalCases, casesLoading: externalLoading, children, ...gridProps }, ref) => {
  const [searchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');

  // 1. Fetch Data (skip if external cases provided)
  const { data: fetchedCases, isLoading: fetchLoading } = useCodingQualitySummary(ruleId, {
    enabled: !externalCases, // Only fetch if no external cases
  });
  
  // Use external cases if provided, otherwise use fetched
  const cases = externalCases ?? fetchedCases;
  const isLoading = externalCases ? (externalLoading ?? false) : fetchLoading;

  // 2. Consume Filters (Dynamic Wiring)
  const { setFilter, getUpstreamFilters } = useCaseFilters();
  
  // 3. Local State - merge external config with defaults
  const [configInternal, setConfigInternal] = useState(() => ({
    ...DEFAULT_CONFIG,
    ...externalConfig
  }));
  const [showSettings, setShowSettings] = useState(false);
  const [localBrush, setLocalBrush] = useState(null); // Track purely for UI state if needed

  // Wrapper to update config - notifies parent AFTER state update via setTimeout
  const setConfig = React.useCallback((updater) => {
    setConfigInternal(prev => {
      const newConfig = typeof updater === 'function' ? updater(prev) : updater;
      // Notify parent after this render cycle completes
      if (onConfigChange) {
        setTimeout(() => onConfigChange(id, newConfig), 0);
      }
      return newConfig;
    });
  }, [id, onConfigChange]);

  // Alias for reading
  const config = configInternal;

  // Update config when external config changes (from Kaleidoscope)
  React.useEffect(() => {
    if (externalConfig) {
      setConfigInternal(prev => ({
        ...prev,
        ...externalConfig
      }));
    }
  }, [externalConfig]);

  // Helper to check if a field is categorical
  const isCategorical = (fieldName) => {
    const xField = EXPLORER_FIELDS.xAxis.find(f => f.value === fieldName);
    if (xField) return xField.type === 'categorical';
    const yField = EXPLORER_FIELDS.yAxis.find(f => f.value === fieldName);
    return yField?.type === 'categorical';
  };

  // Compute effective aggregation config based on current axes
  // Aggregate by BOTH X and Y values (exact match, no rounding)
  const effectiveAggregation = useMemo(() => {
    if (config.aggregation?.enabled === false) return { enabled: false };
    
    // Always aggregate by both X and Y (exact values)
    return {
      enabled: true,
      keyFields: [config.xField, config.yField]
    };
  }, [config.xField, config.yField, config.aggregation?.enabled]);
  
  // 4. Derived State: Input Cases (filtered by Dynamic Upstream Filters)
  const filteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;

    // Get all active filters from upstream connections
    const upstreamFilters = getUpstreamFilters(id);

    Object.values(upstreamFilters).forEach(filter => {
       if (!filter) return;
       
       // Handle Brush Filter (from Summary)
       if (filter.min !== undefined && filter.max !== undefined) {
           const { min, max, field } = filter;
           result = result.filter(c => {
               const val = c[field] || 0;
               return val >= min && val <= max;
           });
       }
       // Handle Slicer/List Filter (Arrays of values)
       else if (Array.isArray(filter)) {
           // We don't know the field name unless the filter object tells us, 
           // OR we assume the ID tells us (not robust).
           // Ideally filter object is { field: 'service_line', values: [...] }
           // If it's just IDs (Case List), we filter by ID.
           // Let's assume standardized filter object: { type: 'range'|'set', field, value }
           // BUT current Summary implementation sends: { min, max, field } -> Range
           // Current Explorer implementation sends: [id1, id2] -> Set of IDs
           
           // Heuristic for now (Robustify later):
           if (filter.length > 0 && typeof filter[0] === 'string' && filter[0].includes('|')) {
               // Case IDs
               const selectedIds = new Set(filter);
               result = result.filter(c => selectedIds.has(c.case_id));
           } 
           // Todo: Add standard "Slicer" format support here
       }
    });

    return result;
  }, [cases, getUpstreamFilters, id]);

  // 5. Derived State: Output Cases (filtered by local Brush)
  const outputCount = localBrush ? localBrush.length : filteredCases.length;

  if (!ruleId) {
     return (
      <TileWrapper 
        ref={ref}
        style={style}
        className={className}
        title={title}
        icon="bi-scatter-chart" 
        accent="purple"
        id={id}
        tileType={TILE_TYPES.EXPLORER}
        isEditMode={isEditMode}
        onRemove={onRemove}
        onTitleChange={onTitleChange}
        {...gridProps}
      >
        <div className="h-100 d-flex align-items-center justify-content-center text-muted">Select a rule to explore cases.</div>
      </TileWrapper>
     );
  }

  const handleBrush = (selectedCases) => {
    // Publish filter using this tile's ID
    if (!selectedCases || selectedCases.length === 0) {
        setLocalBrush(null);
        setFilter(id, null);
    } else {
        setLocalBrush(selectedCases);
        // Publish list of IDs
        setFilter(id, selectedCases.map(c => c.case_id));
    }
  };

  return (
    <TileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title}
      icon="bi-scatter-chart" 
      accent="purple"
      id={id}
      tileType={TILE_TYPES.EXPLORER}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={filteredCases?.length || 0} 
          outputCount={outputCount} 
          label="Cases"
          isLoading={isLoading}
          upstreamName="Upstream Tiles" // Generic for now
          downstreamName="Downstream"
          tileName="Case Explorer"
          onClearIn={() => {
             // TODO: Clear specific upstream
          }}
          onClearOut={() => handleBrush([])}
        />
      }
      actions={
        <Dropdown show={showSettings} onToggle={setShowSettings} align="end">
          <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent">
            <button 
              className={`btn-icon-border ${showSettings ? 'bg-light text-primary border-primary' : ''}`}
              onClick={() => setShowSettings(!showSettings)}
              title="Visualization Settings"
            >
              <i className="bi bi-sliders"></i>
            </button>
          </Dropdown.Toggle>
          <Dropdown.Menu className="p-0 border-0 shadow" style={{ minWidth: '240px', background: 'transparent' }}>
            <ExplorerSettings 
              config={config}
              onConfigChange={setConfig}
            />
          </Dropdown.Menu>
        </Dropdown>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column bg-white">
        {/* Chart Area */}
        {isLoading ? (
          <div className="h-100 d-flex align-items-center justify-content-center"><Spinner size="sm" /></div>
        ) : (
            <ScatterChart 
              data={filteredCases} 
              xField={config.xField}
              yField={config.yField}
              colorField={config.colorField || 'overall_final_category'}
            sizeField={config.sizeField || 'count'}
            aggregation={effectiveAggregation}
            selectedCases={localBrush}
              onBrush={handleBrush}
            />
        )}
      </div>
      {children}
    </TileWrapper>
  );
});

export default ExplorerTile;
