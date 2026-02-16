import React, { useState, useMemo, forwardRef, useEffect } from 'react';
import { Spinner, Dropdown } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import SlicerBarChart from './charts/SlicerBarChart';
import SlicerSettings from './slicer/SlicerSettings';
import TileFilterDropdown from './filters/TileFilterDropdown';

// Hooks & Context
import { useCodingQualitySummary } from '../api/queries';
import { useCaseFilters } from '../context/CaseFilterContext';
import { TILE_TYPES } from '../constants/tileRegistry';
import { extractLabels, aggregateLabels, sortData } from '../utils/slicerDataProcessor';
import { applyCodeFilters, extractAvailableValues } from '../utils/codeFilterUtils';

// Dimension hook for responsive charts (with callback ref for proper re-mount handling)
const useElementSize = () => {
    const [size, setSize] = useState({ width: 0, height: 0 });
    const observerRef = React.useRef(null);

    const ref = React.useCallback((node) => {
        // Clean up previous observer
        if (observerRef.current) {
            observerRef.current.disconnect();
        }
        
        if (node) {
            // Get initial size immediately
            const rect = node.getBoundingClientRect();
            setSize({ width: rect.width, height: rect.height });
            
            // Set up observer for future changes
            observerRef.current = new ResizeObserver((entries) => {
            const { width, height } = entries[0].contentRect;
            setSize({ width, height });
        });
            observerRef.current.observe(node);
        }
    }, []);

    // Cleanup on unmount
    useEffect(() => {
        return () => {
            if (observerRef.current) {
                observerRef.current.disconnect();
            }
        };
    }, []);

    return [ref, size];
};

const SlicerTile = forwardRef(({ style, className, id, title = "Slicer", initialConfig, initialSelection, configVersion, isEditMode, onRemove, onTitleChange, onConfigChange, onSelectionChange, children, ...gridProps }, ref) => {
  const [searchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');

  // 1. Fetch Data
  const { data: cases, isLoading } = useCodingQualitySummary(ruleId);

  // 2. Consume Filters (Dynamic Wiring)
  const { setFilter, getUpstreamFilters } = useCaseFilters();
  
  // 3. Local Config & State
  const [config, setConfigInternal] = useState({
      labelType: 'all',
      yAxis: 'assessment',
      stackBy: 'codeType',
      sortBy: 'total_desc',
      minOccurrences: 1,
      ...initialConfig // Merge optional initial config
  });
  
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
  
  // Update config when initialConfig prop changes (from Kaleidoscope)
  useEffect(() => {
    if (initialConfig) {
      setConfigInternal(prev => ({
        ...prev,
        ...initialConfig
      }));
    }
  }, [initialConfig, id]);
  
  const [selectedStacks, setSelectedStacksInternal] = useState(() => {
    // Initialize from initialSelection if provided
    if (initialSelection?.stacks) {
      return new Set(initialSelection.stacks);
    }
    return new Set();
  }); // Set of "yKey|stackKey"

  // Wrapper to update selection - notifies parent AFTER state update via setTimeout
  const setSelectedStacks = React.useCallback((updater) => {
    setSelectedStacksInternal(prev => {
      const newSelection = typeof updater === 'function' ? updater(prev) : updater;
      // Notify parent after this render cycle completes
      if (onSelectionChange) {
        setTimeout(() => onSelectionChange(id, { stacks: Array.from(newSelection) }), 0);
      }
      return newSelection;
    });
  }, [id, onSelectionChange]);

  // Apply initial selection from Kaleidoscope config (or clear if no selection)
  // configVersion changes when a new config is loaded, forcing this to run
  useEffect(() => {
    if (configVersion) {
      // Config was loaded - apply or clear selection based on initialSelection
      if (initialSelection?.stacks && initialSelection.stacks.length > 0) {
        setSelectedStacksInternal(new Set(initialSelection.stacks));
      } else {
        // Clear selection when loading a config with no selection
        setSelectedStacksInternal(new Set());
        setFilter(id, null);
      }
    }
  }, [configVersion, initialSelection, id, setFilter]);

  const [showSettings, setShowSettings] = useState(false);
  const [codeFilters, setCodeFilters] = useState([]); // Local code filters (CPT, ICD, MOD)
  const [containerRef, { width, height }] = useElementSize();

  // 4a. Filter Logic: Cases after upstream filters (IN count)
  const upstreamFilteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;

    // Get all active filters from upstream connections
    const upstreamFilters = getUpstreamFilters(id);

    Object.values(upstreamFilters).forEach(filter => {
       if (!filter) return;
       
       if (filter.min !== undefined && filter.max !== undefined) {
           const { min, max, field: filterField } = filter;
           result = result.filter(c => {
               const val = c[filterField] || 0;
               return val >= min && val <= max;
           });
       }
       else if (Array.isArray(filter)) {
           if (filter.length > 0 && typeof filter[0] === 'string' && filter[0].includes('|')) {
               const selectedIds = new Set(filter);
               result = result.filter(c => selectedIds.has(c.case_id));
           } else if (filter.length > 0 && filter.type === 'categorical') {
               // Handle Categorical filter from another Slicer or source
           }
       }
    });

    return result;
  }, [cases, getUpstreamFilters, id]);

  // 4b. Filter Logic: Cases after local code filters (for chart & OUT count)
  const filteredCases = useMemo(() => {
    if (codeFilters.length === 0) return upstreamFilteredCases;
    return applyCodeFilters(upstreamFilteredCases, codeFilters);
  }, [upstreamFilteredCases, codeFilters]);

  // 4c. Extract available values for filter autocomplete
  const availableValues = useMemo(() => {
    return extractAvailableValues(upstreamFilteredCases);
  }, [upstreamFilteredCases]);

  // 5. Data Processing for Visualization
  const chartData = useMemo(() => {
      if (!filteredCases) return [];
      
      // Step 1: Extract
      const labels = extractLabels(filteredCases, config.labelType);
      
      // Step 2: Aggregate
      const aggregated = aggregateLabels(labels, config.yAxis, config.stackBy);
      
      // Step 3: Filter
      const filtered = aggregated.filter(d => d.total >= config.minOccurrences);
      
      // Step 4: Sort
      return sortData(filtered, config.sortBy);
      
  }, [filteredCases, config]);

  // 6. Handle Single Stack Click (Toggle)
  const handleSelectionChange = (stackId) => {
      const nextSelection = new Set(selectedStacks);
      if (nextSelection.has(stackId)) {
          nextSelection.delete(stackId);
      } else {
          nextSelection.add(stackId);
      }
      
      setSelectedStacks(nextSelection);
      updateFilter(nextSelection);
  };
  
  // 7. Handle Row Selection (Y-axis label click - toggles all stacks in the row)
  const handleRowSelection = (rowStackIds) => {
      // Toggle Logic:
      // If ALL stacks in the row are already selected, DESELECT them.
      // Otherwise, SELECT all of them (add to current selection).
      
      let allPresent = true;
      for (let id of rowStackIds) {
          if (!selectedStacks.has(id)) {
              allPresent = false;
              break;
          }
      }
      
      const nextSelection = new Set(selectedStacks);
      if (allPresent) {
          // Deselect all stacks in this row
          rowStackIds.forEach(id => nextSelection.delete(id));
      } else {
          // Select all stacks in this row
          rowStackIds.forEach(id => nextSelection.add(id));
      }
      
      setSelectedStacks(nextSelection);
      updateFilter(nextSelection);
  };
  
  const updateFilter = React.useCallback((selectionSet) => {
      if (!chartData || chartData.length === 0) return;
      
      const selectedCaseIds = new Set();
          
      chartData.forEach(group => {
          const yKey = group.yKey;
          Object.keys(group.stacks).forEach(stackKey => {
              const currentId = `${yKey}|${stackKey}`;
              if (selectionSet.has(currentId)) {
                  // Add all case IDs associated with this stack
                  group.stacks[stackKey].caseIds.forEach(cid => selectedCaseIds.add(cid));
              }
          });
      });
      
      // Publish Filter: Set of Case IDs
      if (selectedCaseIds.size > 0) {
      setFilter(id, Array.from(selectedCaseIds));
      } else {
          setFilter(id, null);
      }
  }, [chartData, id, setFilter]);

  // Effect: Publish filter whenever selectedStacks or chartData changes
  // This ensures filter is published when selection is restored from initialSelection
  useEffect(() => {
      if (selectedStacks.size > 0 && chartData.length > 0) {
          updateFilter(selectedStacks);
      }
  }, [selectedStacks, chartData, updateFilter, id]);

  // Recalculate output count for badge
  const effectiveOutputCount = useMemo(() => {
      if (selectedStacks.size === 0) return filteredCases.length;
      
      const selectedCaseIds = new Set();
      chartData.forEach(group => {
          const yKey = group.yKey;
          Object.keys(group.stacks).forEach(stackKey => {
              const currentId = `${yKey}|${stackKey}`;
              if (selectedStacks.has(currentId)) {
                  group.stacks[stackKey].caseIds.forEach(cid => selectedCaseIds.add(cid));
              }
          });
      });
      return selectedCaseIds.size;
  }, [chartData, selectedStacks, filteredCases.length]);

  // Calculate output count based on selection
  const outputCount = selectedStacks.size > 0 
    ? effectiveOutputCount // Use the pre-calculated effective count
    : filteredCases.length;


  if (!ruleId) {
     return (
      <TileWrapper 
        ref={ref}
        style={style}
        className={className}
        title={title} 
        accent="purple"
        id={id}
        tileType={TILE_TYPES.SLICER}
        isEditMode={isEditMode}
        onRemove={onRemove}
        onTitleChange={onTitleChange}
        {...gridProps}
      >
        <div className="h-100 d-flex align-items-center justify-content-center text-muted">Select a rule.</div>
      </TileWrapper>
     );
  }

  return (
    <TileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title} 
      accent="purple"
      id={id}
      tileType={TILE_TYPES.SLICER}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={upstreamFilteredCases?.length || 0} 
          outputCount={selectedStacks.size > 0 || codeFilters.length > 0 ? effectiveOutputCount : upstreamFilteredCases?.length || 0}
          isLoading={isLoading}
          upstreamName="Explorer"
          downstreamName="Case List"
          tileName={title}
          onClearIn={() => { /* Clear upstream */ }}
          onClearOut={(selectedStacks.size > 0 || codeFilters.length > 0) ? () => {
              setSelectedStacks(new Set());
              setCodeFilters([]);
              setFilter(id, null);
          } : null}
        />
      }
      actions={
          <>
            {/* Code Filter Dropdown */}
            <TileFilterDropdown 
                filters={codeFilters}
                onFiltersChange={setCodeFilters}
                onApply={(filters) => {
                    setCodeFilters(filters);
                    // Clear selection when filters change
                    setSelectedStacks(new Set());
                    setFilter(id, null);
                }}
                onClear={() => {
                    setCodeFilters([]);
                    setSelectedStacks(new Set());
                    setFilter(id, null);
                }}
                availableValues={availableValues}
            />
            
            {/* Settings Dropdown */}
            <Dropdown show={showSettings} onToggle={setShowSettings} align="end">
                <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent" id={`slicer-settings-${id}`}>
                    <button 
                        className={`btn-icon-border ${showSettings ? 'bg-light text-primary border-primary' : ''}`}
                        onClick={() => setShowSettings(!showSettings)}
                    >
                        <i className="bi bi-sliders"></i>
                    </button>
                </Dropdown.Toggle>
                <Dropdown.Menu className="p-0 border-0 shadow" style={{ minWidth: '240px', background: 'transparent' }}>
                    <SlicerSettings 
                        config={config} 
                        onUpdate={(k, v) => setConfig(prev => ({ ...prev, [k]: v }))} 
                    />
                </Dropdown.Menu>
            </Dropdown>
          </>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column bg-white overflow-hidden position-relative" ref={containerRef}>
          {isLoading ? (
              <div className="flex-grow-1 d-flex align-items-center justify-content-center"><Spinner size="sm" /></div>
          ) : chartData.length === 0 ? (
              <div className="flex-grow-1 d-flex align-items-center justify-content-center text-muted">
                  No data available
              </div>
          ) : (
              <div className="flex-grow-1" style={{ minHeight: 0, display: 'flex', flexDirection: 'column' }}>
                  {width > 0 && height > 0 ? (
                      <SlicerBarChart 
                          data={chartData}
                          config={config}
                          width={width}
                          height={height}
                          onSelectionChange={handleSelectionChange}
                          onRowSelection={handleRowSelection}
                          selectedStacks={selectedStacks}
                      />
                  ) : (
                    <div className="flex-grow-1 d-flex align-items-center justify-content-center text-muted">
                          Initializing...
                    </div>
                  )}
              </div>
          )}
      </div>
      {children}
    </TileWrapper>
  );
});

export default SlicerTile;
