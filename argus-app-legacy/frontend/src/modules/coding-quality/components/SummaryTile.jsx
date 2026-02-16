import React, { useState, useMemo, forwardRef, useEffect } from 'react';
import { Spinner } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';

// Components
import RuleSelector from './summary/RuleSelector';
import MetadataRow from './summary/MetadataRow';
import ScoreSelector from './summary/ScoreSelector';
import NuancedKPIGrid from './summary/NuancedKPIGrid';
import CaseDistributionChart from './charts/CaseDistributionChart';

// Hooks & Context
import { useRuleIds, useCodingQualitySummary } from '../api/queries';
import { useCaseFilters } from '../context/CaseFilterContext';
import { TILE_TYPES } from '../constants/tileRegistry';

// Utils
import { processCases } from '../utils/dataProcessor';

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

const LAST_RULE_ID_KEY = 'codingQuality_lastRuleId';

const SummaryTile = forwardRef(({ style, className, id, title = "Summary", isEditMode, onRemove, onTitleChange, children, ...gridProps }, ref) => {
  // 1. URL State (The Rule)
  const [searchParams, setSearchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');
  
  // Restore last rule ID from localStorage on initial load (if no rule in URL)
  useEffect(() => {
    if (!ruleId) {
      const lastRuleId = localStorage.getItem(LAST_RULE_ID_KEY);
      if (lastRuleId) {
        setSearchParams({ rule_id: lastRuleId }, { replace: true });
      }
    }
  }, []); // Only run once on mount
  
  // Save rule ID to localStorage whenever it changes
  useEffect(() => {
    if (ruleId) {
      localStorage.setItem(LAST_RULE_ID_KEY, ruleId);
    }
  }, [ruleId]);
  
  // 2. Global Filter State (The Cohort)
  const { filters, setFilter, clearAllFilters } = useCaseFilters();
  
  // 3. Local View State (UI only)
  const [scoreField, setScoreField] = useState('total_new_score');
  const [hoverInfo, setHoverInfo] = useState(null); // { count, min, max, type }

  // 4. Data Fetching
  const { data: rules, isLoading: rulesLoading } = useRuleIds();
  const { data: rawCases, isLoading: casesLoading } = useCodingQualitySummary(ruleId);
  
  // Process Cases: Augment with Original/Ideal logic
  const cases = useMemo(() => {
      if (!rawCases) return null;
      return processCases(rawCases);
  }, [rawCases]);

  // Find current rule metadata
  const currentRule = useMemo(() => rules?.find(r => r.rule_id === ruleId), [rules, ruleId]);

  // Derive health system from cases (all cases in a rule typically share the same health_system)
  const healthSystem = useMemo(() => {
    if (!cases || cases.length === 0) return null;
    // Get unique health systems from cases
    const systems = [...new Set(cases.map(c => c.health_system).filter(Boolean))];
    return systems.length === 1 ? systems[0] : systems.join(', ');
  }, [cases]);

  // Actions
  const handleSelectRule = (newRuleId) => {
    setSearchParams({ rule_id: newRuleId });
    clearAllFilters(); 
  };

  const handleBrush = (range) => {
    setFilter(id, range ? { ...range, field: scoreField } : null);
  };

  // Derived State: Filtered Cohort
  const filteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;
    
    const myFilter = filters[id];
    if (myFilter) {
      const { min, max, field } = myFilter;
      result = result.filter(c => {
        const val = c[field] || 0;
        return val >= min && val <= max;
      });
    }
    return result;
  }, [cases, filters, id]);

  // Calculate Metrics (average scores with 2 decimals)
  const metrics = useMemo(() => {
      if (!filteredCases) return {};
      
      const calculateAvg = (field) => {
          if (filteredCases.length === 0) return '0.00';
          const total = filteredCases.reduce((acc, c) => acc + (c[field] || 0), 0);
          return (total / filteredCases.length).toFixed(2);
      };

      // Calculate total acceptability for the MetadataRow (cases where total_new_score >= 9.8)
      const acceptableCases = filteredCases.filter(c => (c.total_new_score || 0) >= 9.8).length;
      const totalAcceptability = filteredCases.length > 0 
          ? ((acceptableCases / filteredCases.length) * 100).toFixed(0) 
          : 0;

      return {
          total: { avg: calculateAvg('total_new_score') },
          cpt: { avg: calculateAvg('cpt_new_score') },
          icd: { avg: calculateAvg('icd_new_score') },
          modifier: { avg: calculateAvg('modifier_new_score') },
          acceptability: totalAcceptability
      };
  }, [filteredCases]);

  // Determine Active Category
  const activeCategory = useMemo(() => {
      if (scoreField.includes('total')) return null; 
      if (scoreField.includes('cpt')) return 'CPT';
      if (scoreField.includes('icd')) return 'ICD';
      if (scoreField.includes('modifier')) return 'Modifier';
      return null;
  }, [scoreField]);

  return (
    <TileWrapper 
      ref={ref}
      style={style}
      className={className}
      title={title}
      accent="purple"
      id={id}
      tileType={TILE_TYPES.SUMMARY}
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
          downstreamName="Case Explorer"
          tileName="Coding Quality Summary"
          onClearOut={() => setFilter(id, null)}
        />
      }
      {...gridProps}
    >
      <div className="h-100 d-flex overflow-hidden" style={{ fontFamily: '"Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif' }}>
        
        {/* LEFT: Control Panel (Master) */}
        <div className="d-flex flex-column border-end bg-white p-3" style={{ width: '250px', flexShrink: 0 }}>
          
          {/* 1. Search (Top) */}
          <div className="mb-3">
            <RuleSelector 
                rules={rules} 
                selectedRuleId={ruleId} 
                onSelectRule={handleSelectRule}
                isLoading={rulesLoading}
            />
          </div>

          {/* SCORE CARD CONTAINER */}
          {cases && (
            <div className="card shadow-sm border rounded overflow-hidden">
                
                {/* 2. Metadata Section */}
                {currentRule && (
                    <div className="px-3 pt-3 pb-2 bg-white">
                        <MetadataRow 
                            casesCount={currentRule.case_count}
                            serviceLine={ensureArray(currentRule.service_lines).join(', ') || '—'} 
                            healthSystem={ensureArray(currentRule.health_systems).join(', ') || healthSystem || '—'} 
                            acceptability={metrics.acceptability || 0}
                            labelTypes={ensureArray(currentRule.label_types)}
                            enrichmentLevel={currentRule.enrichment_level}
                            caseLevelEvaluation={currentRule.case_level_evaluation}
                        />
                    </div>
                )}

                {/* 3. Score Selector - All 4 scores in one row */}
                <div className="px-3 pb-3 bg-white">
                    <ScoreSelector 
                        totalScore={metrics.total?.avg || '0.00'}
                        cptScore={metrics.cpt?.avg || '0.00'}
                        icdScore={metrics.icd?.avg || '0.00'}
                        modifierScore={metrics.modifier?.avg || '0.00'}
                        activeField={scoreField}
                        onSelect={(field) => {
                            setScoreField(field);
                            if (filters[id]) setFilter(id, null);
                        }}
                    />
                </div>

                {/* 4. Export Button */}
                <div className="px-3 pb-2 bg-white">
                    <button
                        className="btn w-100 d-flex align-items-center justify-content-center gap-2"
                        style={{
                            backgroundColor: '#f8f9fa',
                            border: '1px solid #e9ecef',
                            borderRadius: '6px',
                            color: '#495057',
                            fontSize: '0.7rem',
                            fontWeight: 500,
                            padding: '6px 12px',
                            transition: 'all 0.15s ease'
                        }}
                        onMouseOver={(e) => {
                            e.currentTarget.style.borderColor = '#973DDA';
                            e.currentTarget.style.color = '#973DDA';
                            e.currentTarget.style.backgroundColor = 'rgba(151, 61, 218, 0.05)';
                        }}
                        onMouseOut={(e) => {
                            e.currentTarget.style.borderColor = '#e9ecef';
                            e.currentTarget.style.color = '#495057';
                            e.currentTarget.style.backgroundColor = '#f8f9fa';
                        }}
                        onClick={() => {
                            // TODO: Implement export functionality
                            // TODO: Implement export functionality
                        }}
                    >
                        <i className="bi bi-download" style={{ fontSize: '0.85rem' }}></i>
                        Export
                    </button>
                </div>
            </div>
          )}
          
          {/* Spacer */}
          <div className="flex-grow-1"></div>

        </div>

        {/* RIGHT: Visualization (Detail) */}
        <div className="flex-grow-1 d-flex flex-column overflow-hidden bg-white">
          
            {casesLoading ? (
                <div className="h-100 d-flex align-items-center justify-content-center">
                    <Spinner animation="border" variant="primary" />
                </div>
            ) : !cases ? (
                <div className="text-center text-muted mt-5 p-3">Please select a rule to view analysis.</div>
            ) : (
                <>
                    {/* 1. Nuanced KPI Header */}
                    <div className="px-3 pt-3 pb-2 animate-fade-in">
                         <NuancedKPIGrid data={filteredCases} category={activeCategory} />
                    </div>

                    {/* 2. Chart Area */}
                    <div className="flex-grow-1 d-flex flex-column overflow-hidden px-3 pb-2">
                        <div className="flex-grow-1 position-relative" style={{ minHeight: 0 }}>
                            <CaseDistributionChart 
                                data={cases} 
                                scoreField={scoreField}
                                selectedRange={filters[id]}
                                onBrush={handleBrush}
                                onHover={setHoverInfo}
                                className="h-100"
                            />
                        </div>
                    </div>

                    {/* 3. Info Footer - flush with borders */}
                    <div 
                        className="tile-info-footer px-3 border-top d-flex align-items-center"
                        style={{ 
                            fontSize: '11px', 
                            backgroundColor: '#f8f9fa',
                            height: '32px',
                            color: '#495057'
                        }}
                    >
                        {hoverInfo ? (
                            // Hover state - show bin details
                            <>
                                <i className="bi bi-bar-chart-fill me-1" style={{ color: '#973DDA' }}></i>
                                <strong style={{ color: '#212529' }}>{hoverInfo.count}</strong>
                                <span style={{ color: '#6c757d' }}>&nbsp;{hoverInfo.count === 1 ? 'case' : 'cases'} with score&nbsp;</span>
                                <strong style={{ color: '#212529' }}>{hoverInfo.min}–{hoverInfo.max}</strong>
                            </>
                        ) : filters[id] ? (
                            // Selection state - show selection details
                            <>
                                <i className="bi bi-funnel-fill me-1" style={{ color: '#6c757d' }}></i>
                                <strong style={{ color: '#212529' }}>{filteredCases.length}</strong>
                                <span style={{ color: '#6c757d' }}>&nbsp;{filteredCases.length === 1 ? 'case' : 'cases'} selected&nbsp;</span>
                                <span style={{ color: '#6c757d' }}>({filters[id].min.toFixed(2)}–{filters[id].max.toFixed(2)})</span>
                            </>
                        ) : (
                            // Default state - show instructions
                            <span style={{ color: '#adb5bd', fontStyle: 'italic' }}>
                                Hover over bars for details, brush to select cases
                            </span>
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

export default SummaryTile;
