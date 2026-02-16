// SummaryTile - Summary tile with 4 histograms for Quality Report
// Similar structure to coding-quality SummaryTile but with side-by-side histogram layout

import React, { useState, useMemo, forwardRef, useEffect, useCallback } from 'react';
import { Spinner } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';

// Reused components from coding-quality
import RuleSelector from '@/modules/coding-quality/components/summary/RuleSelector';

// New chart component
import MultiHistogramChart from './charts/MultiHistogramChart';

// Hooks & Context
import { useQualityReportRuleIds, useQualityReportCases } from '../api/queries';
import { useCaseFilters } from '@/modules/coding-quality/context/CaseFilterContext';

// Utils
import { processCases } from '@/modules/coding-quality/utils/dataProcessor';
import { exportCasesToCSV } from '../utils/csvExporter';
import { generateHTMLReport } from '../utils/htmlExporter';

// Tile Registry
import { QR_TILE_TYPES } from '../constants/tileRegistry';

const LAST_RULE_ID_KEY = 'qualityReport_lastRuleId';

// Helper to ensure array format (handles string JSON or already-array)
const ensureArray = (val) => {
  if (!val) return [];
  if (Array.isArray(val)) return val;
  if (typeof val === 'string') {
    try {
      const parsed = JSON.parse(val);
      return Array.isArray(parsed) ? parsed : [];
    } catch {
      return [];
    }
  }
  return [];
};

const SummaryTile = forwardRef(({ 
  style, 
  className, 
  id = 'qr_summary_01', 
  title = "Summary", 
  isEditMode, 
  onRemove, 
  onTitleChange,
  children, 
  ...gridProps 
}, ref) => {
  // URL State
  const [searchParams, setSearchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');
  
  // Restore last rule ID from localStorage on initial load
  useEffect(() => {
    if (!ruleId) {
      const lastRuleId = localStorage.getItem(LAST_RULE_ID_KEY);
      if (lastRuleId) {
        setSearchParams({ rule_id: lastRuleId }, { replace: true });
      }
    }
  }, []);
  
  // Save rule ID to localStorage whenever it changes
  useEffect(() => {
    if (ruleId) {
      localStorage.setItem(LAST_RULE_ID_KEY, ruleId);
    }
  }, [ruleId]);
  
  // Filter Context
  const { filters, setFilter, clearAllFilters } = useCaseFilters();
  
  // Local State
  const [hoverInfo, setHoverInfo] = useState(null);

  // Data Fetching - uses quality-report specific endpoints (sampled cases table)
  const { data: rules, isLoading: rulesLoading } = useQualityReportRuleIds();
  const { data: rawCases, isLoading: casesLoading } = useQualityReportCases(ruleId);
  
  // Process Cases
  const cases = useMemo(() => {
    if (!rawCases) return null;
    return processCases(rawCases);
  }, [rawCases]);

  // Find current rule metadata
  const currentRule = useMemo(() => rules?.find(r => r.rule_id === ruleId), [rules, ruleId]);

  // Derive health system from cases
  const healthSystem = useMemo(() => {
    if (!cases || cases.length === 0) return null;
    const systems = [...new Set(cases.map(c => c.health_system).filter(Boolean))];
    return systems.length === 1 ? systems[0] : systems.join(', ');
  }, [cases]);

  // Derive service line from rule or cases
  const serviceLine = useMemo(() => {
    if (currentRule?.service_line) return currentRule.service_line;
    if (!cases || cases.length === 0) return null;
    const lines = [...new Set(cases.map(c => c.service_line).filter(Boolean))];
    return lines.length === 1 ? lines[0] : lines.join(', ');
  }, [currentRule, cases]);

  // Get enrichment level and label types from current rule
  const enrichmentLevel = currentRule?.enrichment_level;
  const labelTypes = useMemo(() => ensureArray(currentRule?.label_types), [currentRule]);

  // Current filter from this tile
  const myFilter = filters[id];

  // Filtered cases based on brush selection
  const filteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;
    
    if (myFilter) {
      const { min, max, field } = myFilter;
      result = result.filter(c => {
        const val = c[field] || 0;
        return val >= min && val <= max;
      });
    }
    return result;
  }, [cases, myFilter]);

  // Actions
  const handleSelectRule = (newRuleId) => {
    setSearchParams({ rule_id: newRuleId });
    clearAllFilters();
  };

  const handleBrush = (range) => {
    if (range) {
      setFilter(id, { min: range.min, max: range.max, field: range.field });
    } else {
      setFilter(id, null);
    }
  };

  const handleClearFilter = () => {
    setFilter(id, null);
  };

  // Export handlers
  const handleExportCSV = useCallback(() => {
    if (filteredCases && filteredCases.length > 0) {
      exportCasesToCSV(filteredCases, ruleId);
    }
  }, [filteredCases, ruleId]);

  const handleExportHTML = useCallback(() => {
    if (!filteredCases || filteredCases.length === 0) return;
    
    // Calculate stats for the report
    const stats = {
      totalCount: filteredCases.length,
      avgTotal: filteredCases.reduce((sum, c) => sum + (c.total_score || 0), 0) / filteredCases.length,
      avgCpt: filteredCases.reduce((sum, c) => sum + (c.cpt_score || 0), 0) / filteredCases.length,
      avgIcd: filteredCases.reduce((sum, c) => sum + (c.icd_score || 0), 0) / filteredCases.length,
      avgMod: filteredCases.reduce((sum, c) => sum + (c.mod_score || 0), 0) / filteredCases.length,
    };
    
    generateHTMLReport(ruleId, filteredCases, stats);
  }, [filteredCases, ruleId]);

  // Loading state
  const isLoading = rulesLoading || (ruleId && casesLoading);

  return (
    <TileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title}
      accent="purple"
      id={id}
      tileType={QR_TILE_TYPES.SUMMARY}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={cases?.length || 0} 
          outputCount={filteredCases?.length || 0} 
          label="Cases"
          isLoading={casesLoading}
          upstreamName="Database"
          downstreamName="Explorer"
          tileName="Quality Report"
          onClearOut={myFilter ? handleClearFilter : null}
        />
      }
      {...gridProps}
    >
      <div className="h-100 d-flex overflow-hidden">
        
        {/* LEFT: Control Panel */}
        <div 
          className="d-flex flex-column border-end bg-white p-3" 
          style={{ width: '250px', flexShrink: 0 }}
        >
          {/* Rule Selector */}
          <div className="mb-3">
            <RuleSelector 
              rules={rules} 
              selectedRuleId={ruleId} 
              onSelectRule={handleSelectRule}
              isLoading={rulesLoading}
            />
          </div>

          {/* Metadata */}
          {currentRule && (
            <div className="mb-3">
              {/* Row 1: Health System & Service Line */}
              <div className="d-flex gap-2 mb-2">
                <div className="flex-grow-1">
                  <div className="text-uppercase text-muted" style={{ fontSize: '0.6rem', letterSpacing: '0.5px', fontWeight: 500, marginBottom: '2px' }}>
                    Health System
                  </div>
                  <span style={{ fontSize: '0.7rem', fontWeight: 500, padding: '3px 8px', borderRadius: '6px', display: 'inline-block', backgroundColor: '#f8f9fa', color: '#495057', border: '1px solid #e9ecef' }}>
                    {healthSystem || '—'}
                  </span>
                </div>
                <div className="flex-grow-1">
                  <div className="text-uppercase text-muted" style={{ fontSize: '0.6rem', letterSpacing: '0.5px', fontWeight: 500, marginBottom: '2px' }}>
                    Service Line
                  </div>
                  <span style={{ fontSize: '0.7rem', fontWeight: 500, padding: '3px 8px', borderRadius: '6px', display: 'inline-block', backgroundColor: '#f8f9fa', color: '#495057', border: '1px solid #e9ecef' }}>
                    {serviceLine || '—'}
                  </span>
                </div>
              </div>

              {/* Row 2: Enrichment & Labels */}
              <div className="mb-2">
                <div className="text-uppercase text-muted" style={{ fontSize: '0.6rem', letterSpacing: '0.5px', fontWeight: 500, marginBottom: '2px' }}>
                  Enrichment & Labels
                </div>
                <div className="d-flex align-items-center flex-wrap gap-1">
                  <span style={{ fontSize: '0.7rem', fontWeight: 500, padding: '3px 8px', borderRadius: '6px', display: 'inline-block', backgroundColor: '#f8f9fa', color: '#495057', border: '1px solid #e9ecef' }}>
                    {enrichmentLevel != null ? `L${enrichmentLevel}` : '—'}
                  </span>
                  {labelTypes && labelTypes.length > 0 && (
                    <>
                      <span style={{ color: '#dee2e6', margin: '0 4px', fontWeight: 300 }}>│</span>
                      {labelTypes.map(lt => (
                        <span key={lt} style={{ fontSize: '0.7rem', fontWeight: 500, padding: '3px 8px', borderRadius: '6px', display: 'inline-block', backgroundColor: '#f8f9fa', color: '#495057', border: '1px solid #e9ecef' }}>
                          {lt}
                        </span>
                      ))}
                    </>
                  )}
                </div>
              </div>

              {/* Row 3: Cases */}
              <div 
                className="text-center py-2 px-2"
                style={{ backgroundColor: '#f8f9fa', borderRadius: '6px' }}
              >
                <div className="text-uppercase text-muted" style={{ fontSize: '0.6rem', letterSpacing: '0.5px', fontWeight: 500 }}>
                  Cases
                </div>
                <span style={{ fontSize: '0.85rem', fontWeight: 600, color: '#212529' }}>
                  {currentRule.case_count?.toLocaleString() || '—'}
                </span>
              </div>
            </div>
          )}

          {/* Spacer */}
          <div className="flex-grow-1" />

          {/* Export Buttons */}
          <div className="d-flex flex-column gap-2">
            <button
              className="btn btn-sm d-flex align-items-center justify-content-center gap-2"
              style={{
                backgroundColor: '#f8f9fa',
                border: '1px solid #e9ecef',
                borderRadius: '6px',
                color: '#495057',
                fontSize: '12px',
                fontWeight: 500,
                padding: '8px 12px',
              }}
              onClick={handleExportCSV}
              disabled={!filteredCases || filteredCases.length === 0}
              onMouseOver={(e) => {
                e.currentTarget.style.borderColor = 'var(--cmx-purple)';
                e.currentTarget.style.color = 'var(--cmx-purple)';
              }}
              onMouseOut={(e) => {
                e.currentTarget.style.borderColor = '#e9ecef';
                e.currentTarget.style.color = '#495057';
              }}
            >
              <i className="bi bi-download"></i>
              Export CSV
            </button>
            
            <button
              className="btn btn-sm d-flex align-items-center justify-content-center gap-2"
              style={{
                backgroundColor: '#f8f9fa',
                border: '1px solid #e9ecef',
                borderRadius: '6px',
                color: '#495057',
                fontSize: '12px',
                fontWeight: 500,
                padding: '8px 12px',
              }}
              onClick={handleExportHTML}
              disabled={!filteredCases || filteredCases.length === 0}
              onMouseOver={(e) => {
                e.currentTarget.style.borderColor = 'var(--cmx-purple)';
                e.currentTarget.style.color = 'var(--cmx-purple)';
              }}
              onMouseOut={(e) => {
                e.currentTarget.style.borderColor = '#e9ecef';
                e.currentTarget.style.color = '#495057';
              }}
            >
              <i className="bi bi-file-earmark-code"></i>
              Export HTML
            </button>
          </div>
        </div>

        {/* RIGHT: 4 Histograms */}
        <div className="flex-grow-1 d-flex flex-column" style={{ minWidth: 0 }}>
          {isLoading ? (
            <div className="d-flex align-items-center justify-content-center h-100">
              <Spinner animation="border" variant="secondary" size="sm" />
              <span className="ms-2 text-muted">Loading...</span>
            </div>
          ) : !ruleId ? (
            <div className="d-flex align-items-center justify-content-center h-100 text-muted">
              <div className="text-center">
                <i className="bi bi-search d-block mb-2" style={{ fontSize: '2rem', opacity: 0.4 }}></i>
                <div>Select a Rule ID to view data</div>
              </div>
            </div>
          ) : (
            <>
              {/* Histograms - with padding */}
              <div className="flex-grow-1 p-3" style={{ minHeight: 0 }}>
                <MultiHistogramChart
                  data={cases}
                  selectedRange={myFilter}
                  onBrush={handleBrush}
                  onHover={setHoverInfo}
                />
              </div>

              {/* Hover Info Bar - flush to edges, matching Case Explorer */}
              <div 
                className="d-flex align-items-center"
                style={{ 
                  backgroundColor: '#f8f9fa', 
                  fontSize: '11px',
                  padding: '0 12px',
                  height: '32px',
                  color: '#495057',
                  borderTop: '1px solid #e9ecef',
                }}
              >
                {hoverInfo ? (
                  <span>
                    <strong>{hoverInfo.label}</strong>: {hoverInfo.count} cases 
                    ({hoverInfo.min} - {hoverInfo.max})
                  </span>
                ) : myFilter ? (
                  <span>
                    Filtered by <strong>{myFilter.field.replace('_new_score', '').toUpperCase()}</strong>: {myFilter.min.toFixed(2)} - {myFilter.max.toFixed(2)}
                    <span 
                      className="ms-2 text-primary" 
                      style={{ cursor: 'pointer' }}
                      onClick={handleClearFilter}
                    >
                      Clear
                    </span>
                  </span>
                ) : (
                  <span className="fst-italic">Brush on a histogram to filter cases</span>
                )}
              </div>
            </>
          )}
        </div>
      </div>
      {children}
    </TileWrapper>
  );
});

SummaryTile.displayName = 'SummaryTile';

export default SummaryTile;

