/**
 * Curator Tile (Sunburst Explorer)
 * 
 * The essential exploration tile with:
 * - Hierarchy Builder button (opens modal)
 * - Zoomable sunburst visualization (uses displayData from context)
 * - Legend bar shows track breadcrumbs (preselected + drilled)
 * - Info bar shows hover instructions or default guidance
 * - Right-click context menu for sampling
 * - Integrated case list view (toggle from sunburst)
 */
import React, { useState, useCallback, useMemo, useEffect, useRef } from 'react';
import { Spinner, Table, Form, Badge, Button } from 'react-bootstrap';
import TileWrapper from '@/components/layout/TileWrapper';
import { useCurator } from '../context/CuratorContext';
import { useCases, useHierarchy } from '../api/queries';
import { getColumnDisplayText } from '../constants/columns';
import HierarchyBuilderModal from './HierarchyBuilderModal';
import SunburstChart from './charts/SunburstChart';
import SunburstContextMenu from './SunburstContextMenu';
import CuratorCaseDetailModal from './CuratorCaseDetailModal';


export default function CuratorSunburstTile({ id, isEditMode }) {
  const [title, setTitle] = useState('Curator');
  const [showHierarchyModal, setShowHierarchyModal] = useState(false);
  const [fetchSegment, setFetchSegment] = useState(null);
  const [hoveredSegment, setHoveredSegment] = useState(null);
  const [previewSampleCount, setPreviewSampleCount] = useState(50); // For sampling from preview
  const [hoveredActionBtn, setHoveredActionBtn] = useState(null); // For info bar tooltips
  
  const {
    rawHierarchyData,
    loadRawHierarchyData,
    setRawDataLoading,
    setRawDataError,
    hierarchy,
    track,
    effectiveRootLevel,
    displayData,
    drilldownPath,
    currentFocus,
    setCurrentFocus,
    drillDown,
    drillUp,
    contextMenu,
    showContextMenu,
    hideContextMenu,
    loadFetchedCases,
    // Case list state
    caseListSource,
    currentCases,
    selectedCaseIds,
    toggleCaseSelection,
    selectAllCases,
    deselectAllCases,
    addToBasket,
    clearCaseList,
    // View mode
    sunburstViewMode,
    switchToSunburstView,
    // Case detail modal
    selectedCaseForDetail,
    showCaseDetail,
    hideCaseDetail,
    // Hand-picked cases / conditions
    addHandpickedCases,
    addSamplingCondition,
    // Fetch requests from Router
    pendingFetchRequest,
    clearPendingFetchRequest,
  } = useCurator();
  
  // ═══════════════════════════════════════════════════════════════════
  // AUTO-LOAD: Fetch hierarchy data on mount with default hierarchy
  // ═══════════════════════════════════════════════════════════════════
  const shouldAutoFetch = !rawHierarchyData.isLoaded && !rawHierarchyData.isLoading;
  const { data: autoFetchData, isLoading: autoFetchLoading, error: autoFetchError } = useHierarchy(
    { level: 0, filters: {} },
    { enabled: shouldAutoFetch }
  );
  
  // Store auto-fetched data in context
  useEffect(() => {
    if (autoFetchLoading) {
      setRawDataLoading(true);
    } else if (autoFetchError) {
      setRawDataError(autoFetchError.message);
    } else if (autoFetchData?.nodes) {
      loadRawHierarchyData(autoFetchData.nodes, autoFetchData.metadata);
    }
  }, [autoFetchData, autoFetchLoading, autoFetchError, loadRawHierarchyData, setRawDataLoading, setRawDataError]);
  
  // Keep a ref to the segment we're fetching for (to use in useEffect)
  const fetchSegmentRef = useRef(null);
  
  // Update ref when fetchSegment changes
  useEffect(() => {
    if (fetchSegment) {
      fetchSegmentRef.current = fetchSegment;
    }
  }, [fetchSegment]);
  
  // ═══════════════════════════════════════════════════════════════════
  // Listen for fetch requests from Router (condition fetch button)
  // ═══════════════════════════════════════════════════════════════════
  useEffect(() => {
    if (pendingFetchRequest && !fetchSegment) {
      console.log('%c🎯 PROCESSING FETCH REQUEST FROM ROUTER', 'color: #8b5cf6; font-weight: bold', pendingFetchRequest);
      
      // Set the fetch segment from the request
      setFetchSegment(pendingFetchRequest.segment);
      
      // Clear the pending request
      clearPendingFetchRequest();
    }
  }, [pendingFetchRequest, fetchSegment, clearPendingFetchRequest]);
  
  // Build complete filters from segment (including ancestorPath for hierarchy filters like fbl_match_status)
  const buildFetchFilters = (segment) => {
    if (!segment) return {};
    
    const filters = {};
    
    // Add direct segment properties
    if (segment.health_system_code) filters.health_system_code = [segment.health_system_code];
    if (segment.service_line) filters.service_line = [segment.service_line];
    if (segment.automation_category) filters.automation_category = [segment.automation_category];
    
    // Add ALL filters from ancestorPath (includes hierarchy levels like fbl_match_status)
    if (segment.ancestorPath) {
      segment.ancestorPath.forEach(({ column, value }) => {
        if (column && value && !filters[column]) {
          filters[column] = [value];
        }
      });
    }
    
    return filters;
  };
  
  // Fetch cases when user selects "Fetch cases" from context menu or preview sampling
  const { data: fetchedCasesData, isFetching: isFetchingCases, isSuccess: fetchSuccess } = useCases(
    {
      filters: buildFetchFilters(fetchSegment),
      limit: fetchSegment?.limit || 100,
      sample_random: true,
    },
    {
      enabled: Boolean(fetchSegment),
    }
  );
  
  // Handle successful fetch - load cases into context (and optionally add to basket)
  useEffect(() => {
    if (fetchSuccess && fetchedCasesData?.cases && fetchSegmentRef.current) {
      const segment = fetchSegmentRef.current;
      const cases = fetchedCasesData.cases;
      
      console.log('%c✅ CASES FETCHED', 'color: #10b981; font-weight: bold', {
        count: cases.length,
        segment,
        autoAddToBasket: segment.autoAddToBasket,
      });
      
      // If autoAddToBasket flag is set, add directly to basket
      if (segment.autoAddToBasket && segment.condition_id) {
        // Build condition label
        const conditionParts = [];
        if (segment.ancestorPath) {
          segment.ancestorPath.forEach(({ value }) => {
            if (value) conditionParts.push(value);
          });
        } else if (segment.value) {
          conditionParts.push(segment.value);
        }
        const conditionLabel = conditionParts.length > 0 
          ? conditionParts.join(' › ') 
          : 'Sampled Selection';
        
        // Build filters from segment
        const condition = {};
        if (segment.health_system_code) condition.health_system_code = segment.health_system_code;
        if (segment.service_line) condition.service_line = segment.service_line;
        if (segment.automation_category) condition.automation_category = segment.automation_category;
        if (segment.ancestorPath) {
          segment.ancestorPath.forEach(({ column, value }) => {
            if (column && value) condition[column] = value;
          });
        }
        
        // Merge existing UCIs (hand-picked, locked) with newly fetched cases (unlocked)
        // Existing UCIs come from the segment.existingUcis passed from the condition
        const existingUcis = segment.existingUcis || [];
        const existingCases = existingUcis.map(uci => ({
          uci: uci,
          case_id: uci,
          locked: true, // Hand-picked cases are locked
          health_system_code: '',
          service_line: '',
        }));
        
        // Filter out any fetched cases that match existing UCIs (shouldn't happen, but safety check)
        const existingUciSet = new Set(existingUcis);
        const newCases = cases
          .filter(c => !existingUciSet.has(c.uci) && !existingUciSet.has(c.case_id))
          .map(c => ({ ...c, locked: false }));
        
        // Combine: existing locked cases + newly fetched unlocked cases
        const allCases = [...existingCases, ...newCases];
        
        addToBasket({
          condition_id: segment.condition_id,
          condition,
          conditionLabel,
          cases: allCases,
          sample_count: allCases.length,
          source: 'fetch',
          segment,
        });
        
        console.log('%c🛒 AUTO-ADDED TO BASKET', 'color: #10b981; font-weight: bold', {
          condition_id: segment.condition_id,
          existingUcis: existingUcis.length,
          fetchedCases: newCases.length,
          totalCases: allCases.length,
        });
        
        // Switch to sunburst view (basket is visible, cases are in)
        switchToSunburstView();
      } else {
        // Normal flow - load into case list for manual selection
        loadFetchedCases(cases, segment);
      }
      
      setFetchSegment(null);
      fetchSegmentRef.current = null;
    }
  }, [fetchSuccess, fetchedCasesData, loadFetchedCases, addToBasket, switchToSunburstView]);
  
  // Handle fetch from preview sampling section
  const handleFetchFromPreview = useCallback(() => {
    if (!caseListSource?.segment) return;
    
    // Use the segment from preview but with custom limit
    setFetchSegment({
      ...caseListSource.segment,
      limit: previewSampleCount,
    });
  }, [caseListSource, previewSampleCount]);
  
  // Handle context menu actions
  const handleContextMenu = useCallback((segment, position) => {
    console.log('%c📍 handleContextMenu called', 'color: #ec4899; font-weight: bold', {
      segment: segment?.value,
      position,
    });
    showContextMenu({
      ...segment,
      onFetchCases: (seg) => {
        setFetchSegment(seg);
      },
    }, position);
  }, [showContextMenu]);
  
  // Handle hover
  const handleHover = useCallback((segment) => {
    setHoveredSegment(segment);
  }, []);
  
  // Header button for hierarchy builder
  const headerControls = (
    <button
      className="btn-icon-border"
      onClick={() => setShowHierarchyModal(true)}
      title="Hierarchy Builder"
    >
      <i className="bi bi-layers"></i>
    </button>
  );
  
  // Build track breadcrumbs for legend bar
  // Shows: [preselected levels (grey)] → [drilled levels (active)] → [next level (?)]
  const buildTrackBreadcrumbs = () => {
    const crumbs = [];
    
    // 1. Preselected track levels (from hierarchy builder) - greyed out
    for (let i = 0; i < effectiveRootLevel; i++) {
      const col = hierarchy[i];
      const values = track[col] || [];
      crumbs.push({
        column: col,
        value: values.length === 1 ? values[0] : `${values.length} selected`,
        type: 'preselected', // Grey, locked
      });
    }
    
    // 2. Drilled levels (from user clicking) - active with segment color
    for (const step of drilldownPath) {
      crumbs.push({
        column: step.column,
        value: step.value,
        type: 'drilled',
        color: step.color, // Use the segment's color from the sunburst
      });
    }
    
    // 3. Next level to drill into (if any remaining)
    const nextLevelIndex = effectiveRootLevel + drilldownPath.length;
    if (nextLevelIndex < hierarchy.length) {
      crumbs.push({
        column: hierarchy[nextLevelIndex],
        value: '?',
        type: 'next', // Placeholder
      });
    }
    
    return crumbs;
  };
  
  // Get next level name for hover instructions
  const getNextLevelName = () => {
    const nextLevelIndex = effectiveRootLevel + drilldownPath.length;
    if (nextLevelIndex < hierarchy.length) {
      return getColumnDisplayText(hierarchy[nextLevelIndex]);
    }
    return null;
  };
  
  // Build info bar content based on state
  const getInfoBarContent = () => {
    // If hovering, show instructions
    if (hoveredSegment && !contextMenu.visible) {
      const nextLevel = hoveredSegment.nextLevel 
        ? getColumnDisplayText(hoveredSegment.nextLevel)
        : null;
      
      const pillStyle = {
        backgroundColor: '#f1f5f9',
        color: '#1e293b',
        fontSize: '0.65rem',
        fontWeight: 500,
        border: '1px solid #cbd5e1',
      };
      
      return (
        <span className="info-active d-flex align-items-center gap-2 justify-content-center w-100">
          {nextLevel ? (
            <>
              <span className="d-flex align-items-center gap-1">
                <span className="badge" style={pillStyle}>left click</span>
                <span>to drill into <strong>{nextLevel}</strong></span>
              </span>
              <span className="text-muted">|</span>
            </>
          ) : null}
          <span className="d-flex align-items-center gap-1">
            <span className="badge" style={pillStyle}>right click</span>
            <span>to open sampling options</span>
          </span>
        </span>
      );
    }
    
    // If context menu open, show selection
    if (contextMenu.visible && contextMenu.segment) {
      return (
        <span className="info-active text-center w-100">
          <strong>{contextMenu.segment.value}</strong>
          {' — '}
          {contextMenu.segment.count?.toLocaleString() || '?'} cases
        </span>
      );
    }
    
    // Default instructions
    return (
      <span className="info-instruction">
        Hover over segments to explore • Right-click to sample • Use{' '}
        <button 
          className="btn btn-link btn-sm p-0 text-decoration-none" 
          onClick={() => setShowHierarchyModal(true)}
          style={{ fontSize: 'inherit', verticalAlign: 'baseline' }}
        >
          <i className="bi bi-layers me-1"></i>Hierarchy Builder
        </button>
        {' '}to customize view
      </span>
    );
  };
  
  // Loading state
  const isLoading = rawHierarchyData.isLoading;
  const hasData = rawHierarchyData.isLoaded && displayData?.children?.length > 0;
  const needsSetup = !rawHierarchyData.isLoaded && !isLoading;
  
  const trackCrumbs = buildTrackBreadcrumbs();
  
  // ═══════════════════════════════════════════════════════════════════
  // CASE LIST LOGIC
  // ═══════════════════════════════════════════════════════════════════
  
  // Build filters from segment
  const buildFiltersFromSegment = (segment) => {
    const filters = {};
    if (segment?.health_system_code) filters.health_system_code = segment.health_system_code;
    if (segment?.service_line) filters.service_line = segment.service_line;
    if (segment?.automation_category) filters.automation_category = segment.automation_category;
    
    // Also include ancestorPath filters
    if (segment?.ancestorPath) {
      segment.ancestorPath.forEach(({ column, value }) => {
        if (value && column) filters[column] = value;
      });
    }
    
    return filters;
  };
  
  /**
   * Add selected cases to basket AS a new sampling condition.
   * Cases are marked as locked (hand-picked).
   * Creates both the condition and the basket item.
   */
  const handleAddAsCondition = () => {
    if (selectedCaseIds.size === 0) return;
    
    const segment = caseListSource?.segment;
    const selectedCases = currentCases.filter(c => selectedCaseIds.has(c.case_id));
    const filters = buildFiltersFromSegment(segment);
    
    // Use addHandpickedCases - creates condition + basket item with locked UCIs
    addHandpickedCases(selectedCases, filters);
    
    // Clear selection after adding
    deselectAllCases();
  };
  
  /**
   * Add selected cases to basket (simple add - no condition created).
   * For quick basket operations without creating a formal condition.
   */
  const handleAddToBasket = () => {
    if (selectedCaseIds.size === 0) return;
    
    const segment = caseListSource?.segment;
    const selectedCases = currentCases.filter(c => selectedCaseIds.has(c.case_id));
    
    // Build condition from the segment (this is where cases were fetched FROM)
    const condition = buildFiltersFromSegment(segment);
    
    // Build condition label from segment path
    const conditionParts = [];
    if (segment?.ancestorPath) {
      segment.ancestorPath.forEach(({ value }) => {
        if (value) conditionParts.push(value);
      });
    } else {
      // Fallback to segment value
      if (segment?.value) conditionParts.push(segment.value);
    }
    const conditionLabel = conditionParts.length > 0 
      ? conditionParts.join(' › ') 
      : 'Custom Selection';
    
    addToBasket({
      condition,
      conditionLabel,
      cases: selectedCases.map(c => ({ ...c, locked: false })), // Not locked for simple add
      sample_count: selectedCases.length,
      source: caseListSource?.type,
      segment: segment,
    });
    
    // Clear selection after adding
    deselectAllCases();
  };
  
  // All selected on current page?
  const allOnPageSelected = currentCases.length > 0 && 
    currentCases.every(c => selectedCaseIds.has(c.case_id));
  
  // Toggle all on page
  const handleToggleAllOnPage = () => {
    if (allOnPageSelected) {
      currentCases.forEach(c => {
        if (selectedCaseIds.has(c.case_id)) {
          toggleCaseSelection(c.case_id);
        }
      });
    } else {
      currentCases.forEach(c => {
        if (!selectedCaseIds.has(c.case_id)) {
          toggleCaseSelection(c.case_id);
        }
      });
    }
  };
  
  // Handle clicking on a case row to show detail
  const handleCaseClick = (caseItem) => {
    showCaseDetail(caseItem);
  };
  
  // ═══════════════════════════════════════════════════════════════════
  // RENDER: SUNBURST VIEW
  // ═══════════════════════════════════════════════════════════════════
  const renderSunburstView = () => (
    <>
      {/* Legend Bar - Track Breadcrumbs */}
      <div className="tile-legend-bar d-flex align-items-center gap-1 flex-wrap">
        {trackCrumbs.length > 0 ? (
          trackCrumbs.map((crumb, i) => (
            <span key={`${crumb.column}-${i}`} className="d-flex align-items-center gap-1">
              {i > 0 && <span className="text-muted" style={{ fontSize: '0.7rem' }}>›</span>}
              <span 
                className={`badge ${
                  crumb.type === 'preselected' 
                    ? 'bg-secondary bg-opacity-50' 
                    : crumb.type === 'next'
                      ? 'bg-light text-muted border'
                      : '' // drilled - custom color
                }`}
                style={{ 
                  fontSize: '0.65rem', 
                  fontWeight: crumb.type === 'next' ? 'normal' : '500',
                  ...(crumb.type === 'drilled' && crumb.color ? {
                    backgroundColor: crumb.color,
                    color: '#fff',
                  } : {}),
                }}
                title={getColumnDisplayText(crumb.column)}
              >
                {crumb.type === 'preselected' && (
                  <i className="bi bi-lock-fill me-1" style={{ fontSize: '0.55rem' }}></i>
                )}
                {crumb.value}
              </span>
            </span>
          ))
        ) : hierarchy.length > 0 ? (
          /* Show hierarchy levels when no track/drilldown yet */
          <div className="d-flex align-items-center gap-1">
            <span className="text-muted small me-1">Levels:</span>
            {hierarchy.map((col, i) => (
              <span key={col} className="d-flex align-items-center gap-1">
                {i > 0 && <span className="text-muted" style={{ fontSize: '0.6rem' }}>→</span>}
                <span 
                  className="badge bg-light text-muted border"
                  style={{ fontSize: '0.6rem', fontWeight: 'normal' }}
                >
                  {getColumnDisplayText(col)}
                </span>
              </span>
            ))}
          </div>
        ) : (
          <span className="text-muted small">
            Loading hierarchy...
          </span>
        )}
      </div>
      
      {/* Sunburst Chart */}
      <div 
        className="flex-grow-1 position-relative d-flex align-items-center justify-content-center" 
        style={{ minHeight: 200, padding: 5, overflow: 'hidden' }}
      >
        {isLoading ? (
          <div className="position-absolute top-50 start-50 translate-middle text-center">
            <Spinner animation="border" variant="primary" size="sm" />
            <div className="small text-muted mt-2">Loading hierarchy data...</div>
          </div>
        ) : needsSetup ? (
          <div className="position-absolute top-50 start-50 translate-middle text-center text-muted">
            <Spinner animation="border" variant="secondary" size="sm" />
            <div className="small mt-2">Initializing...</div>
          </div>
        ) : !hasData ? (
          <div className="position-absolute top-50 start-50 translate-middle text-center text-muted">
            <i className="bi bi-pie-chart fs-1 d-block mb-2" style={{ opacity: 0.3 }}></i>
            <div className="small mt-2">
              No data found for current filters.
              <br />
              <button 
                className="btn btn-link btn-sm p-0 mt-1"
                onClick={() => setShowHierarchyModal(true)}
              >
                Open Hierarchy Builder
              </button>
              {' '}to adjust your view.
            </div>
          </div>
        ) : (
          <SunburstChart
            displayData={displayData}
            onDrillDown={(drillPath) => drillDown(drillPath)}
            onDrillUp={drillUp}
            onContextMenu={handleContextMenu}
            onHover={handleHover}
            focusNode={currentFocus}
            onFocusChange={setCurrentFocus}
            selectedSegment={contextMenu.visible ? contextMenu.segment : null}
          />
        )}
      </div>
      
      {/* Info Bar */}
      <div className="tile-info-tooltip-bar">
        {getInfoBarContent()}
      </div>
    </>
  );
  
  // ═══════════════════════════════════════════════════════════════════
  // RENDER: CASES VIEW
  // ═══════════════════════════════════════════════════════════════════
  
  const isPreviewMode = caseListSource?.type === 'sample';
  const isFetchMode = caseListSource?.type === 'fetch';
  
  // Build segment filter pills for display
  const getSegmentPills = () => {
    const segment = caseListSource?.segment;
    if (!segment) return [];
    
    const pills = [];
    if (segment.health_system_code) pills.push({ key: 'health_system_code', value: segment.health_system_code });
    if (segment.service_line) pills.push({ key: 'service_line', value: segment.service_line });
    if (segment.automation_category) pills.push({ key: 'automation_category', value: segment.automation_category });
    
    // Also check ancestorPath for additional filters
    if (segment.ancestorPath) {
      segment.ancestorPath.forEach(({ column, value }) => {
        if (value && !pills.find(p => p.key === column)) {
          pills.push({ key: column, value });
        }
      });
    }
    
    return pills;
  };
  
  const segmentPills = getSegmentPills();
  
  const renderCasesView = () => (
    <>
      {/* Legend Bar - Navigation + Stats */}
      <div className="tile-legend-bar d-flex align-items-center justify-content-between">
        <div className="d-flex align-items-center gap-3">
          <button
            className="btn btn-sm btn-link p-0 text-decoration-none d-flex align-items-center gap-1"
            onClick={switchToSunburstView}
            style={{ color: 'var(--cmx-purple)' }}
          >
            <i className="bi bi-arrow-left"></i>
            <span>Back to Sunburst</span>
          </button>
          <span className="text-muted">|</span>
          <span className="legend-stat">
            <span className="legend-value">{currentCases.length}</span>
            <span className="legend-label">{isPreviewMode ? 'Previewed' : 'Cases'}</span>
          </span>
          {isFetchMode && (
            <span className="legend-stat">
              <span className="legend-value">{selectedCaseIds.size}</span>
              <span className="legend-label">Selected</span>
            </span>
          )}
          {caseListSource?.segment?.value && (
            <>
              <span className="text-muted">|</span>
              <span className="small text-muted">
                from <strong>{caseListSource.segment.value}</strong>
              </span>
            </>
          )}
        </div>
        <Badge 
          bg={isPreviewMode ? 'warning' : 'success'} 
          className={isPreviewMode ? 'text-dark' : ''}
        >
          {isPreviewMode ? 'Preview' : 'Full Data'}
        </Badge>
      </div>
      
      {/* Main Content Area */}
      <div className="flex-grow-1 d-flex flex-column overflow-hidden">
        {currentCases.length === 0 ? (
          <div className="flex-grow-1 d-flex align-items-center justify-content-center text-muted">
            <div className="text-center">
              <i className="bi bi-list-ul fs-1 d-block mb-2" style={{ opacity: 0.3 }}></i>
              <div className="small">
                No cases loaded.<br />
                Right-click a sunburst segment to load cases.
              </div>
            </div>
          </div>
        ) : (
          <>
            {/* Case Table - takes ~65-70% in preview, full height in fetch */}
            <div 
              className="overflow-auto"
              style={{ flex: '1 1 auto', minHeight: 0 }}
            >
              <Table hover size="sm" className="mb-0" style={{ fontSize: '0.8rem', tableLayout: 'fixed' }}>
                <thead>
                  <tr>
                    {/* Checkbox column only in fetch mode */}
                    {isFetchMode && (
                      <th style={{ 
                        position: 'sticky', top: 0, zIndex: 10, width: '40px',
                        backgroundColor: '#fef6f4', borderBottom: '1px solid #e9ecef',
                        padding: '6px 8px', verticalAlign: 'middle'
                      }}>
                        <Form.Check
                          type="checkbox"
                          checked={allOnPageSelected}
                          onChange={handleToggleAllOnPage}
                          title="Select all"
                        />
                      </th>
                    )}
                    {[
                      { label: 'Case ID', width: '100px' },
                      { label: 'Service Line', width: '80px' },
                      { label: 'Automation Category', width: '110px' },
                      { label: 'Case Status', width: '80px' },
                      { label: 'Predicted CPTs', width: '120px' },
                      { label: 'Predicted ICDs', width: '120px' },
                      { label: 'Predicted MODs', width: '80px' },
                    ].map(col => (
                      <th 
                        key={col.label}
                        style={{ 
                          position: 'sticky', top: 0, zIndex: 10,
                          width: col.width,
                          whiteSpace: 'nowrap',
                          fontSize: '0.55rem',
                          fontWeight: 600,
                          letterSpacing: '0.3px',
                          color: '#6c757d',
                          textTransform: 'uppercase',
                          padding: '6px 8px',
                          verticalAlign: 'middle',
                          backgroundColor: '#fef6f4',
                          borderBottom: '1px solid #e9ecef'
                        }}
                      >
                        {col.label}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {currentCases.map((caseItem) => {
                    // Parse code arrays - use CMX/SCIT predicted codes
                    const cpts = caseItem.procedure_list_cmx_scit || [];
                    const icds = caseItem.diagnosis_list_scit || [];
                    const mods = caseItem.modifier_list_cmx_scit || [];
                    
                    return (
                      <tr 
                        key={caseItem.case_id}
                        style={{ cursor: 'pointer' }}
                        className={isFetchMode && selectedCaseIds.has(caseItem.case_id) ? 'table-primary' : ''}
                        onClick={() => handleCaseClick(caseItem)}
                      >
                        {/* Checkbox only in fetch mode */}
                        {isFetchMode && (
                          <td 
                            onClick={(e) => e.stopPropagation()}
                            style={{ verticalAlign: 'middle' }}
                          >
                            <Form.Check
                              type="checkbox"
                              checked={selectedCaseIds.has(caseItem.case_id)}
                              onChange={() => toggleCaseSelection(caseItem.case_id)}
                            />
                          </td>
                        )}
                        <td 
                          className="text-truncate font-monospace" 
                          style={{ fontSize: '0.7rem', verticalAlign: 'middle' }}
                          title={caseItem.case_id}
                        >
                          {caseItem.case_id?.length > 16 
                            ? `${caseItem.case_id.substring(0, 6)}...${caseItem.case_id.substring(caseItem.case_id.length - 6)}`
                            : caseItem.case_id || '—'}
                        </td>
                        <td style={{ verticalAlign: 'middle' }}>{caseItem.service_line || '—'}</td>
                        <td style={{ verticalAlign: 'middle' }}>{caseItem.automation_category || '—'}</td>
                        <td style={{ verticalAlign: 'middle' }}>
                          <span 
                            className="badge fw-normal"
                            style={{
                              fontSize: '0.6rem',
                              background: caseItem.case_status === 'Auto' ? '#10b98115' : '#f59e0b15',
                              color: caseItem.case_status === 'Auto' ? '#059669' : '#d97706',
                              border: `1px solid ${caseItem.case_status === 'Auto' ? '#10b98140' : '#f59e0b40'}`,
                            }}
                          >
                            {caseItem.case_status || '—'}
                          </span>
                        </td>
                        <td style={{ verticalAlign: 'middle' }}>
                          {cpts.length > 0 ? (
                            <span className="d-flex flex-wrap gap-1" title={cpts.join(', ')}>
                              {cpts.slice(0, 2).map((code, i) => (
                                <span key={i} className="badge bg-light text-dark border" style={{ fontSize: '0.6rem', fontWeight: 500 }}>
                                  {code}
                                </span>
                              ))}
                              {cpts.length > 2 && (
                                <span className="text-muted" style={{ fontSize: '0.6rem' }}>+{cpts.length - 2}</span>
                              )}
                            </span>
                          ) : <span className="text-muted">—</span>}
                        </td>
                        <td style={{ verticalAlign: 'middle' }}>
                          {icds.length > 0 ? (
                            <span className="d-flex flex-wrap gap-1" title={icds.join(', ')}>
                              {icds.slice(0, 2).map((code, i) => (
                                <span key={i} className="badge bg-light text-dark border" style={{ fontSize: '0.6rem', fontWeight: 500 }}>
                                  {code}
                                </span>
                              ))}
                              {icds.length > 2 && (
                                <span className="text-muted" style={{ fontSize: '0.6rem' }}>+{icds.length - 2}</span>
                              )}
                            </span>
                          ) : <span className="text-muted">—</span>}
                        </td>
                        <td style={{ verticalAlign: 'middle' }}>
                          {mods.length > 0 ? (
                            <span className="d-flex flex-wrap gap-1" title={mods.join(', ')}>
                              {mods.slice(0, 2).map((code, i) => (
                                <span key={i} className="badge bg-light text-dark border" style={{ fontSize: '0.6rem', fontWeight: 500 }}>
                                  {code}
                                </span>
                              ))}
                              {mods.length > 2 && (
                                <span className="text-muted" style={{ fontSize: '0.6rem' }}>+{mods.length - 2}</span>
                              )}
                            </span>
                          ) : <span className="text-muted">—</span>}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </Table>
              
            </div>
            
            {/* ═══════════════════════════════════════════════════════════════
                CONDITION AREA (bottom ~20% of tile)
                Contains the condition card - sits right above info bar
                ═══════════════════════════════════════════════════════════════ */}
            <div 
              className="condition-area"
              style={{ 
                flex: '0 0 auto',
                minHeight: '70px',
                backgroundColor: 'rgb(254, 246, 244)',
                borderTop: '1px solid #e5e7eb',
                display: 'flex',
                alignItems: 'center',
                justifyContent: 'center',
                padding: '12px 16px',
              }}
            >
              {/* Condition Card */}
              <div className="condition-action-row" style={{ width: '100%' }}>
                {/* Left: Pills + Count */}
                <div className="condition-action-content">
                  {/* Filter Pills */}
                  <div className="condition-action-pills">
                    {segmentPills.length > 0 ? (
                      segmentPills.map(({ key, value }) => (
                        <span 
                          key={key}
                          className="condition-action-pill"
                          style={{
                            backgroundColor: `${caseListSource?.segment?.color || '#973DDA'}15`,
                            color: caseListSource?.segment?.color || '#973DDA',
                            border: `1px solid ${caseListSource?.segment?.color || '#973DDA'}30`,
                          }}
                        >
                          {value}
                        </span>
                      ))
                    ) : (
                      <span className="condition-action-pill condition-action-pill-all">All</span>
                    )}
                  </div>
                  
                  {/* Count - editable in preview, shows selection in fetch */}
                  {isPreviewMode ? (
                    <div className="d-flex align-items-center gap-1">
                      <input
                        type="number"
                        className="condition-action-count-input"
                        value={previewSampleCount}
                        onChange={(e) => setPreviewSampleCount(Math.max(1, parseInt(e.target.value) || 50))}
                        min={1}
                        max={caseListSource?.segment?.count || 1000}
                      />
                      <span className="text-muted" style={{ fontSize: '0.7rem' }}>cases</span>
                    </div>
                  ) : (
                    <div className="d-flex align-items-center gap-1">
                      <span className="condition-action-count">
                        {selectedCaseIds.size > 0 ? selectedCaseIds.size : currentCases.length}
                      </span>
                      <span className="text-muted" style={{ fontSize: '0.7rem' }}>
                        {selectedCaseIds.size > 0 ? 'selected' : 'cases'}
                      </span>
                    </div>
                  )}
                </div>
                
                {/* Right: Action Buttons (same icons as Router) */}
                <div className="condition-action-buttons">
                  {isPreviewMode ? (
                    <>
                      {/* Add as condition to Router */}
                      <button 
                        className="condition-action-btn add"
                        onClick={() => {
                          const filters = buildFiltersFromSegment(caseListSource?.segment);
                          addSamplingCondition(filters, previewSampleCount);
                        }}
                        onMouseEnter={() => setHoveredActionBtn('add-condition')}
                        onMouseLeave={() => setHoveredActionBtn(null)}
                      >
                        <i className="bi bi-plus-circle"></i>
                      </button>
                      {/* Fetch cases */}
                      <button 
                        className="condition-action-btn fetch"
                        onClick={handleFetchFromPreview}
                        disabled={isFetchingCases}
                        onMouseEnter={() => setHoveredActionBtn('fetch')}
                        onMouseLeave={() => setHoveredActionBtn(null)}
                      >
                        <i className="bi bi-database-down"></i>
                      </button>
                      {/* Fetch and send to basket */}
                      <button 
                        className="condition-action-btn run"
                        onClick={() => {
                          const filters = buildFiltersFromSegment(caseListSource?.segment);
                          const newCondition = addSamplingCondition(filters, previewSampleCount);
                          // Trigger fetch with auto-add to basket
                          setFetchSegment({
                            ...caseListSource?.segment,
                            limit: previewSampleCount,
                            condition_id: newCondition?.condition_id,
                            autoAddToBasket: true,
                          });
                        }}
                        onMouseEnter={() => setHoveredActionBtn('run')}
                        onMouseLeave={() => setHoveredActionBtn(null)}
                      >
                        <i className="bi bi-cart-check"></i>
                      </button>
                    </>
                  ) : (
                    <>
                      {/* Add segment as condition to Router (no cases selected needed) */}
                      <button 
                        className="condition-action-btn add"
                        onClick={() => {
                          const filters = buildFiltersFromSegment(caseListSource?.segment);
                          addSamplingCondition(filters, currentCases.length || 50);
                        }}
                        onMouseEnter={() => setHoveredActionBtn('add-condition')}
                        onMouseLeave={() => setHoveredActionBtn(null)}
                      >
                        <i className="bi bi-plus-circle"></i>
                      </button>
                      {/* Add selected cases as locked to basket (creates condition + basket item) */}
                      <button 
                        className="condition-action-btn run"
                        onClick={handleAddAsCondition}
                        disabled={selectedCaseIds.size === 0}
                        onMouseEnter={() => setHoveredActionBtn('basket-locked')}
                        onMouseLeave={() => setHoveredActionBtn(null)}
                      >
                        <i className="bi bi-cart-check"></i>
                      </button>
                    </>
                  )}
                </div>
              </div>
            </div>
          </>
        )}
      </div>
      
      {/* Info Bar - subtle tooltips */}
      <div className="tile-info-tooltip-bar d-flex justify-content-center align-items-center">
        <span className="info-instruction text-center">
          {hoveredActionBtn === 'add-condition' && 'Add as sampling condition to your ticket'}
          {hoveredActionBtn === 'fetch' && 'Fetch cases from database for selection'}
          {hoveredActionBtn === 'run' && 'Sample, fetch, and add directly to basket'}
          {hoveredActionBtn === 'basket-locked' && `Add ${selectedCaseIds.size} selected case${selectedCaseIds.size !== 1 ? 's' : ''} as locked to basket`}
          {!hoveredActionBtn && isPreviewMode && 'Click any row to view case details'}
          {!hoveredActionBtn && isFetchMode && currentCases.length > 0 && `${selectedCaseIds.size} of ${currentCases.length} selected`}
          {!hoveredActionBtn && !isPreviewMode && !isFetchMode && 'Right-click a sunburst segment to load cases'}
        </span>
      </div>
    </>
  );
  
  return (
    <TileWrapper
      id={id}
      tileType="curator-sunburst"
      title={title}
      onTitleChange={setTitle}
      accent="purple"
      isEditMode={isEditMode}
      headerControls={headerControls}
    >
      <div className="d-flex flex-column h-100 position-relative">
        {sunburstViewMode === 'sunburst' ? renderSunburstView() : renderCasesView()}
        
        {/* Global Fetching Overlay - shows regardless of view mode */}
        {isFetchingCases && (
          <div 
            className="position-absolute top-0 start-0 w-100 h-100 d-flex flex-column align-items-center justify-content-center"
            style={{
              backgroundColor: 'rgba(255, 255, 255, 0.92)',
              backdropFilter: 'blur(3px)',
              zIndex: 100,
            }}
          >
            <div className="fetch-loading-animation mb-3">
              <div className="fetch-ring"></div>
              <i className="bi bi-database-down fetch-icon"></i>
            </div>
            <div className="text-muted" style={{ fontSize: '0.85rem' }}>
              Fetching <strong>{fetchSegment?.limit || 100}</strong> cases...
            </div>
            {fetchSegment?.value && (
              <div className="text-muted mt-1" style={{ fontSize: '0.75rem' }}>
                from <span style={{ color: fetchSegment.color || '#973DDA' }}>{fetchSegment.value}</span>
              </div>
            )}
          </div>
        )}
      </div>
      
      {/* Context Menu */}
      <SunburstContextMenu />
      
      {/* Hierarchy Builder Modal */}
      <HierarchyBuilderModal
        show={showHierarchyModal}
        onHide={() => setShowHierarchyModal(false)}
      />
      
      {/* Case Detail Modal */}
      <CuratorCaseDetailModal
        show={Boolean(selectedCaseForDetail)}
        caseData={selectedCaseForDetail}
        onHide={hideCaseDetail}
      />
    </TileWrapper>
  );
}
