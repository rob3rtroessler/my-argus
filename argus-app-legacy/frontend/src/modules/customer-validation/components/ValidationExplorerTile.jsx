// ValidationExplorerTile - Scatter plot visualization for customer validation
// Reuses the same ScatterChart from coding-quality with full settings

import React, { useState, useMemo, forwardRef, useCallback } from 'react';
import { Dropdown, Spinner, Form } from 'react-bootstrap';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';

// Custom ValidationScatterChart with service line grouping + full features
import ValidationScatterChart from './charts/ValidationScatterChart';

// Settings panel
import ValidationExplorerSettings from './explorer/ValidationExplorerSettings';

// Context
import { useCaseFilters } from '@/modules/coding-quality/context/CaseFilterContext';

// Constants
import { CV_TILE_TYPES } from '../constants/tileRegistry';

// Default configuration - HORIZONTAL layout
// X = score (left=low, right=high), Y = category (grouped by service line)
const DEFAULT_CONFIG = {
  xField: 'total_rubric_points',     // Score on X (horizontal)
  yField: 'case_category',           // Category on Y (within service line zones)
  colorField: '_severity',            // Color by derived severity
  sizeField: 'count',                // Size by count when aggregated
  aggregation: { enabled: true }      // Aggregate by default
};

// Default filter state
const DEFAULT_FILTERS = {
  serviceLine: '',
  caseCategory: '',
  cptCode: '',      // Contains specific CPT code
  icdCode: '',      // Contains specific ICD code
  primaryIcd: '',   // Primary ICD (first in list)
};

// Derive severity from score (same logic as before)
const deriveSeverity = (score) => {
  if (score === null || score === undefined) return 'Unknown';
  if (score >= 10) return '0_IDEAL';
  if (score >= 8) return '1_LOW';
  if (score >= 6) return '2_MEDIUM';
  if (score >= 4) return '3_HIGH';
  return '5_CRITICAL';
};

// Helper to extract CPT codes from a case
const extractCPTCodes = (c) => {
  const cptV1 = c.cpt_v1;
  if (!cptV1) return [];
  try {
    const parsed = typeof cptV1 === 'string' ? JSON.parse(cptV1) : cptV1;
    return parsed?.codes || [];
  } catch { return []; }
};

// Helper to extract ICD codes from a case
const extractICDCodes = (c) => {
  const icdV1 = c.icd_v1;
  if (!icdV1) return [];
  try {
    const parsed = typeof icdV1 === 'string' ? JSON.parse(icdV1) : icdV1;
    return parsed?.codes || [];
  } catch { return []; }
};

const ValidationExplorerTile = forwardRef(({ 
  style, 
  className, 
  id = 'cv_explorer_01', 
  title = "Validation Explorer", 
  isEditMode, 
  onRemove, 
  onTitleChange, 
  cases: externalCases, 
  casesLoading: externalLoading,
  selectedSource,
  onOpenSourceModal,
  children, 
  ...gridProps 
}, ref) => {
  // Filter Context
  const { setFilter, getUpstreamFilters } = useCaseFilters();
  
  // Local State
  const [config, setConfig] = useState(DEFAULT_CONFIG);
  const [showSettings, setShowSettings] = useState(false);
  const [showFilters, setShowFilters] = useState(false);
  const [filters, setFilters] = useState(DEFAULT_FILTERS);
  const [localBrush, setLocalBrush] = useState(null);

  // Use external cases
  const isLoading = externalLoading ?? false;

  // Enrich cases with derived fields
  const enrichedCases = useMemo(() => {
    if (!externalCases) return null;
    return externalCases.map(c => {
      const icdCodes = extractICDCodes(c);
      return {
        ...c,
        _severity: deriveSeverity(c.total_rubric_points),
        _cptCodes: extractCPTCodes(c),
        _icdCodes: icdCodes,
        _primaryIcd: icdCodes[0] || null, // First ICD is primary
        // Also ensure boolean acceptability can be used as categorical
        total_acceptability: c.total_acceptability ? 'Acceptable' : 'Not Acceptable',
        icd_acceptability: c.icd_acceptability ? 'Acceptable' : 'Not Acceptable',
        cpt_acceptability: c.cpt_acceptability ? 'Acceptable' : 'Not Acceptable',
      };
    });
  }, [externalCases]);

  // Compute filter options with counts
  const filterOptions = useMemo(() => {
    if (!enrichedCases) return { serviceLines: [], caseCategories: [], cptCodes: [], icdCodes: [], primaryIcds: [] };

    const slCounts = {};
    const ccCounts = {};
    const cptCounts = {};
    const icdCounts = {};
    const primaryIcdCounts = {};

    enrichedCases.forEach(c => {
      // Service Line
      const sl = c.service_line || 'Unknown';
      slCounts[sl] = (slCounts[sl] || 0) + 1;

      // Case Category
      const cc = c.case_category || 'Unknown';
      ccCounts[cc] = (ccCounts[cc] || 0) + 1;

      // CPT codes - count each unique code per case
      c._cptCodes.forEach(code => {
        cptCounts[code] = (cptCounts[code] || 0) + 1;
      });

      // ICD codes - count each unique code per case
      c._icdCodes.forEach(code => {
        icdCounts[code] = (icdCounts[code] || 0) + 1;
      });

      // Primary ICD (first ICD)
      if (c._primaryIcd) {
        primaryIcdCounts[c._primaryIcd] = (primaryIcdCounts[c._primaryIcd] || 0) + 1;
      }
    });

    return {
      serviceLines: Object.entries(slCounts).sort((a, b) => a[0].localeCompare(b[0])),
      caseCategories: Object.entries(ccCounts).sort((a, b) => a[0].localeCompare(b[0])),
      cptCodes: Object.entries(cptCounts).sort((a, b) => b[1] - a[1]), // Sort by count desc
      icdCodes: Object.entries(icdCounts).sort((a, b) => b[1] - a[1]), // Sort by count desc
      primaryIcds: Object.entries(primaryIcdCounts).sort((a, b) => b[1] - a[1]), // Sort by count desc
    };
  }, [enrichedCases]);

  // Apply local filters
  const localFilteredCases = useMemo(() => {
    if (!enrichedCases) return [];
    let result = enrichedCases;

    if (filters.serviceLine) {
      result = result.filter(c => c.service_line === filters.serviceLine);
    }
    if (filters.caseCategory) {
      result = result.filter(c => c.case_category === filters.caseCategory);
    }
    if (filters.cptCode) {
      result = result.filter(c => c._cptCodes.includes(filters.cptCode));
    }
    if (filters.icdCode) {
      result = result.filter(c => c._icdCodes.includes(filters.icdCode));
    }
    if (filters.primaryIcd) {
      result = result.filter(c => c._primaryIcd === filters.primaryIcd);
    }

    return result;
  }, [enrichedCases, filters]);

  // Count active filters
  const activeFilterCount = useMemo(() => {
    let count = 0;
    if (filters.serviceLine) count++;
    if (filters.caseCategory) count++;
    if (filters.cptCode) count++;
    if (filters.icdCode) count++;
    if (filters.primaryIcd) count++;
    return count;
  }, [filters]);

  // Clear all filters
  const clearFilters = () => setFilters(DEFAULT_FILTERS);

  // Compute effective aggregation config based on current axes
  const effectiveAggregation = useMemo(() => {
    if (config.aggregation?.enabled === false) return { enabled: false };
    
    // Always aggregate by both X and Y (exact values)
    return {
      enabled: true,
      keyFields: [config.xField, config.yField]
    };
  }, [config.xField, config.yField, config.aggregation?.enabled]);

  // Apply upstream filters (if any) - start from localFilteredCases
  const filteredCases = useMemo(() => {
    if (!localFilteredCases) return [];
    let result = localFilteredCases;

    const upstreamFilters = getUpstreamFilters(id);

    Object.values(upstreamFilters).forEach(filter => {
      if (!filter) return;
      
      // Handle array of case IDs
      if (Array.isArray(filter)) {
        if (filter.length > 0 && typeof filter[0] === 'string') {
          const selectedIds = new Set(filter);
          result = result.filter(c => selectedIds.has(c.case_id));
        }
      }
    });

    return result;
  }, [localFilteredCases, getUpstreamFilters, id]);

  // Output count
  const outputCount = localBrush ? localBrush.length : filteredCases.length;

  // Handle brush selection
  const handleBrush = useCallback((selectedCases) => {
    if (!selectedCases || selectedCases.length === 0) {
      setLocalBrush(null);
      setFilter(id, null);
    } else {
      setLocalBrush(selectedCases);
      // Publish list of case IDs
      setFilter(id, selectedCases.map(c => c.case_id));
    }
  }, [id, setFilter]);

  // No data state
  if (!enrichedCases && !isLoading) {
    return (
      <TileWrapper 
        ref={ref}
        style={style}
        className={className}
        title={title}
        icon="bi-scatter-chart" 
        accent="purple"
        id={id}
        tileType={CV_TILE_TYPES.EXPLORER}
        isEditMode={isEditMode}
        onRemove={onRemove}
        onTitleChange={onTitleChange}
        {...gridProps}
      >
        <div className="h-100 d-flex align-items-center justify-content-center text-muted">
          No validation cases available.
        </div>
      </TileWrapper>
    );
  }

  return (
    <TileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title}
      icon="bi-scatter-chart" 
      accent="purple"
      id={id}
      tileType={CV_TILE_TYPES.EXPLORER}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={localFilteredCases?.length || 0} 
          outputCount={outputCount} 
          label="Cases"
          isLoading={isLoading}
          upstreamName={activeFilterCount > 0 ? `Filtered (${activeFilterCount})` : (selectedSource ? selectedSource.replace('CODING-QUALITY-CONSTITUTION-', '').replace('CODING-QUALITY-CONSTITUTION', 'All Sources') || 'All Sources' : 'All Sources')}
          downstreamName="Case List"
          tileName="Validation Explorer"
          onClearOut={localBrush ? () => handleBrush([]) : null}
        />
      }
      actions={
        <div className="d-flex align-items-center gap-1">
          {/* Visualization Settings Dropdown */}
          <Dropdown show={showSettings} onToggle={setShowSettings} align="end">
            <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent">
              <button 
                className="btn-icon-border"
                onClick={() => setShowSettings(!showSettings)}
                title="Visualization Settings"
              >
                <i className="bi bi-sliders"></i>
              </button>
            </Dropdown.Toggle>
            <Dropdown.Menu className="p-0 border-0 shadow" style={{ minWidth: '240px', background: 'transparent' }}>
              <ValidationExplorerSettings 
                config={config}
                onConfigChange={setConfig}
              />
            </Dropdown.Menu>
          </Dropdown>

          {/* Filter Dropdown */}
          <Dropdown show={showFilters} onToggle={setShowFilters} align="end">
            <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent">
              <button 
                className="btn-icon-border position-relative"
                onClick={() => setShowFilters(!showFilters)}
                title="Filter Cases"
              >
                <i className="bi bi-funnel"></i>
                {activeFilterCount > 0 && (
                  <span 
                    className="position-absolute badge rounded-pill bg-primary"
                    style={{ 
                      top: '-4px', 
                      right: '-4px', 
                      fontSize: '0.6rem',
                      padding: '2px 5px',
                      minWidth: '16px'
                    }}
                  >
                    {activeFilterCount}
                  </span>
                )}
              </button>
            </Dropdown.Toggle>
            <Dropdown.Menu 
              className="p-3 shadow border" 
              style={{ minWidth: '280px', backgroundColor: '#fff' }}
            >
              <div className="d-flex justify-content-between align-items-center mb-3">
                <span className="fw-bold" style={{ fontSize: '0.85rem' }}>Filters</span>
                {activeFilterCount > 0 && (
                  <button 
                    className="btn btn-link btn-sm p-0 text-decoration-none"
                    onClick={clearFilters}
                    style={{ fontSize: '0.75rem' }}
                  >
                    Clear all
                  </button>
                )}
              </div>

              {/* Service Line Filter */}
              <Form.Group className="mb-3">
                <Form.Label 
                  className="text-uppercase text-muted mb-1" 
                  style={{ fontSize: '0.65rem', fontWeight: 600 }}
                >
                  Service Line
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.serviceLine}
                  onChange={(e) => setFilters(prev => ({ ...prev, serviceLine: e.target.value }))}
                  style={{ fontSize: '0.8rem' }}
                >
                  <option value="">All ({enrichedCases?.length || 0})</option>
                  {filterOptions.serviceLines.map(([sl, count]) => (
                    <option key={sl} value={sl}>{sl} ({count})</option>
                  ))}
                </Form.Select>
              </Form.Group>

              {/* Case Category Filter */}
              <Form.Group className="mb-3">
                <Form.Label 
                  className="text-uppercase text-muted mb-1" 
                  style={{ fontSize: '0.65rem', fontWeight: 600 }}
                >
                  Case Category
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.caseCategory}
                  onChange={(e) => setFilters(prev => ({ ...prev, caseCategory: e.target.value }))}
                  style={{ fontSize: '0.8rem' }}
                >
                  <option value="">All ({enrichedCases?.length || 0})</option>
                  {filterOptions.caseCategories.map(([cc, count]) => (
                    <option key={cc} value={cc}>{cc} ({count})</option>
                  ))}
                </Form.Select>
              </Form.Group>

              {/* Contains CPT Filter */}
              <Form.Group className="mb-3">
                <Form.Label 
                  className="text-uppercase text-muted mb-1" 
                  style={{ fontSize: '0.65rem', fontWeight: 600 }}
                >
                  Contains CPT ({filterOptions.cptCodes?.length || 0} unique)
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.cptCode}
                  onChange={(e) => setFilters(prev => ({ ...prev, cptCode: e.target.value }))}
                  style={{ fontSize: '0.8rem' }}
                >
                  <option value="">All CPT codes</option>
                  {filterOptions.cptCodes?.map(([code, count]) => (
                    <option key={code} value={code}>{code} ({count} cases)</option>
                  ))}
                </Form.Select>
              </Form.Group>

              {/* Contains ICD Filter */}
              <Form.Group className="mb-3">
                <Form.Label 
                  className="text-uppercase text-muted mb-1" 
                  style={{ fontSize: '0.65rem', fontWeight: 600 }}
                >
                  Contains ICD ({filterOptions.icdCodes?.length || 0} unique)
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.icdCode}
                  onChange={(e) => setFilters(prev => ({ ...prev, icdCode: e.target.value }))}
                  style={{ fontSize: '0.8rem' }}
                >
                  <option value="">All ICD codes</option>
                  {filterOptions.icdCodes?.map(([code, count]) => (
                    <option key={code} value={code}>{code} ({count} cases)</option>
                  ))}
                </Form.Select>
              </Form.Group>

              {/* Primary ICD Filter */}
              <Form.Group className="mb-0">
                <Form.Label 
                  className="text-uppercase text-muted mb-1" 
                  style={{ fontSize: '0.65rem', fontWeight: 600 }}
                >
                  Primary ICD ({filterOptions.primaryIcds?.length || 0} unique)
                </Form.Label>
                <Form.Select
                  size="sm"
                  value={filters.primaryIcd}
                  onChange={(e) => setFilters(prev => ({ ...prev, primaryIcd: e.target.value }))}
                  style={{ fontSize: '0.8rem' }}
                >
                  <option value="">All primary ICDs</option>
                  {filterOptions.primaryIcds?.map(([code, count]) => (
                    <option key={code} value={code}>{code} ({count} cases)</option>
                  ))}
                </Form.Select>
              </Form.Group>

              {/* Result count */}
              <div 
                className="mt-3 pt-3 text-center text-muted border-top"
                style={{ fontSize: '0.75rem' }}
              >
                <strong style={{ color: '#973DDA' }}>{localFilteredCases.length}</strong> cases match filters
              </div>
            </Dropdown.Menu>
          </Dropdown>
          
          {/* Data Source Selector */}
          <button 
            className="btn-icon-border"
            onClick={onOpenSourceModal}
            title={selectedSource ? `Source: ${selectedSource}` : 'Select Data Source'}
          >
            <i className="bi bi-folder2-open"></i>
          </button>
        </div>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column bg-white">
        {isLoading ? (
          <div className="h-100 d-flex align-items-center justify-content-center">
            <Spinner size="sm" />
          </div>
        ) : (
          <ValidationScatterChart 
            data={filteredCases} 
            xField={config.xField}
            yField={config.yField}
            colorField={config.colorField || '_severity'}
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

ValidationExplorerTile.displayName = 'ValidationExplorerTile';

export default ValidationExplorerTile;
