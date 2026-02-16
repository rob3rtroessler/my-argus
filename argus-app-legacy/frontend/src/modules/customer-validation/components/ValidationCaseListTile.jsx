// ValidationCaseListTile - Case list table for customer validation
// Displays validation cases with filtering from Explorer

import React, { useMemo, useState, forwardRef, useCallback } from 'react';
import { Table, Spinner, Dropdown, Form } from 'react-bootstrap';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import QualityFingerprint from '@/modules/coding-quality/components/fingerprint/QualityFingerprint';

// Case Detail Modal (local copy for customer-validation customization)
import ValidationCaseModal from './case-detail/ValidationCaseModal';

// Context
import { useCaseFilters } from '@/modules/coding-quality/context/CaseFilterContext';

// Utils
import { processCaseData } from '@/modules/coding-quality/utils/dataProcessor';

// Constants
import { CV_TILE_TYPES } from '../constants/tileRegistry';

// Feedback hooks
import { useFeedbackSummaries } from '../api/queries';

// Derive severity from score
const deriveSeverity = (score) => {
  if (score === null || score === undefined) return 'Unknown';
  if (score >= 10) return 'Ideal';
  if (score >= 8) return 'Low';
  if (score >= 6) return 'Medium';
  if (score >= 4) return 'High';
  return 'Critical';
};

// Severity badge helper (uses derived severity from score)
const getSeverityBadge = (score) => {
  const severity = deriveSeverity(score);
  const colorMap = {
    'Ideal': { color: '#28a745', text: '#1e7e34' },
    'Low': { color: '#17a2b8', text: '#117a8b' },
    'Medium': { color: '#ffc107', text: '#856404' },
    'High': { color: '#fd7e14', text: '#c45d00' },
    'Critical': { color: '#dc3545', text: '#bd2130' },
    'Unknown': { color: '#6c757d', text: '#5a6268' }
  };
  const { color, text } = colorMap[severity] || colorMap['Unknown'];
  return (
    <span 
      className="badge fw-normal" 
      style={{ 
        background: `${color}15`,
        border: `1px solid ${color}50`,
        color: text,
        fontSize: '0.7rem',
        fontWeight: 500
      }}
    >
      {severity}
    </span>
  );
};

const ValidationCaseListTile = forwardRef(({ 
  style, 
  className, 
  id = 'cv_case_list_01', 
  title = "Validation Case List", 
  isEditMode, 
  onRemove, 
  onTitleChange, 
  cases: externalCases, 
  casesLoading: externalLoading,
  children, 
  ...gridProps 
}, ref) => {
  // Filter Context
  const { getUpstreamFilters } = useCaseFilters();

  // Process cases
  const cases = useMemo(() => {
    if (!externalCases) return [];
    return externalCases.map(c => processCaseData(c));
  }, [externalCases]);

  const isLoading = externalLoading ?? false;

  // Fetch feedback summaries for all cases
  const caseIds = useMemo(() => cases.map(c => c.case_id), [cases]);
  const { data: feedbackSummaries = [] } = useFeedbackSummaries(caseIds);
  
  // Create lookup map for feedback summaries
  const feedbackMap = useMemo(() => {
    const map = new Map();
    feedbackSummaries.forEach(s => map.set(s.case_id, s));
    return map;
  }, [feedbackSummaries]);

  // Local State
  const [selectedCase, setSelectedCase] = useState(null);
  const [sortConfig, setSortConfig] = useState({ key: 'total_rubric_points', direction: 'desc' });
  const [showColumnSettings, setShowColumnSettings] = useState(false);
  const [currentPage, setCurrentPage] = useState(1);
  const PAGE_SIZE = 100;

  // Helper to extract codes from case
  const getCptCodes = (c) => c?.mapped_cpt_v1?.codes || [];
  const getIcdCodes = (c) => c?.mapped_icd_v1?.codes || [];
  const getModCodes = (c) => c?.mapped_modifier_v1?.codes || [];
  
  // Helper to determine if any codes were added after assessment
  const hasAddedCodes = (c) => {
    const cptOriginal = c?.mapped_cpt_v1?.original || [];
    const icdOriginal = c?.mapped_icd_v1?.original || [];
    const modOriginal = c?.mapped_modifier_v1?.original || [];
    // Check if any code has original=false (meaning it was added)
    return [...cptOriginal, ...icdOriginal, ...modOriginal].some(orig => orig === false);
  };
  
  // Helper to derive penalty from rubric points (penalty = 10 - score)
  const getPenalty = (c, type) => {
    const scoreKey = type === 'cpt' ? 'cpt_rubric_points' 
                   : type === 'icd' ? 'icd_rubric_points' 
                   : 'modifier_rubric_points';
    const score = c?.[scoreKey];
    return score != null ? 10 - score : null;
  };

  // Column definitions
  const allColumns = useMemo(() => [
    { key: 'case_id', label: 'Case ID', width: '100px', format: (val) => val && val.length > 16 ? `${val.substring(0, 6)}...${val.substring(val.length - 6)}` : val },
    { key: 'fingerprint', label: 'Fingerprint', width: '80px' },
    { key: 'service_line', label: 'Service Line', width: '80px' },
    { key: 'case_category', label: 'Case Category', width: '100px' },
    { key: 'total_rubric_points', label: 'Total Score', width: '70px', format: (val) => val?.toFixed(2) },
    { key: 'cpt_codes', label: 'CPTs', width: '120px' },
    { key: 'icd_codes', label: 'ICDs', width: '120px' },
    { key: 'mod_codes', label: 'MODs', width: '100px' },
    { key: 'severity', label: 'Severity', width: '80px' },
    { key: 'added_codes', label: 'Added Codes', width: '80px' },
    { key: 'is_constitutional_case', label: 'Constitution', width: '85px' },
    { key: 'feedback_status', label: 'Feedback', width: '70px' },
    { key: 'feedback_count', label: '# FB', width: '50px' },
    { key: 'cpt_rubric_points', label: 'CPT Score', width: '70px', format: (val) => val?.toFixed(2) },
    { key: 'icd_rubric_points', label: 'ICD Score', width: '70px', format: (val) => val?.toFixed(2) },
    { key: 'modifier_rubric_points', label: 'MOD Score', width: '70px', format: (val) => val?.toFixed(2) },
    { key: 'cpt_penalty', label: 'CPT Penalty', width: '75px', format: (val) => val != null ? val.toFixed(1) : '—' },
    { key: 'icd_penalty', label: 'ICD Penalty', width: '75px', format: (val) => val != null ? val.toFixed(1) : '—' },
    { key: 'modifier_penalty', label: 'MOD Penalty', width: '75px', format: (val) => val != null ? val.toFixed(1) : '—' },
    { key: 'total_acceptability', label: 'Accept', width: '60px' },
  ], []);

  // Default visible columns (in the requested default order)
  const [visibleColumns, setVisibleColumns] = useState(new Set([
    'case_id', 'fingerprint', 'service_line', 'case_category', 'total_rubric_points', 
    'cpt_codes', 'icd_codes', 'severity', 'added_codes', 
    'is_constitutional_case', 'feedback_status'
  ]));

  // Column order
  const [columnOrder, setColumnOrder] = useState(allColumns.map(c => c.key));
  const [draggedColumn, setDraggedColumn] = useState(null);

  // Filter by upstream (Explorer) selection
  const upstreamFilteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;

    const upstreamFilters = getUpstreamFilters(id);

    Object.values(upstreamFilters).forEach(filter => {
      if (!filter) return;
      
      // Handle array of case IDs (from Explorer)
      if (Array.isArray(filter)) {
        if (filter.length > 0 && typeof filter[0] === 'string') {
          const selectedIds = new Set(filter);
          result = result.filter(c => selectedIds.has(c.case_id));
        }
      }
    });

    return result;
  }, [cases, getUpstreamFilters, id]);

  // Sort logic
  const sortedCases = useMemo(() => {
    if (!upstreamFilteredCases) return [];
    const sorted = [...upstreamFilteredCases];
    
    const getValue = (obj, path) => path.split('.').reduce((o, k) => (o || {})[k], obj);

    sorted.sort((a, b) => {
      if (sortConfig.key === 'fingerprint') {
        const getErrorCount = (c) => (c.metrics?.fp || 0) + (c.metrics?.fn || 0);
        const aErr = getErrorCount(a);
        const bErr = getErrorCount(b);
        return sortConfig.direction === 'asc' ? aErr - bErr : bErr - aErr;
      }
      
      // Handle feedback columns (use feedbackMap with aggregated fields)
      if (sortConfig.key === 'feedback_status') {
        const aFB = feedbackMap.get(a.case_id);
        const bFB = feedbackMap.get(b.case_id);
        // Sort order: disagree (1) > agree (2) > notes only (3) > none (4)
        const getOrder = (fb) => {
          if (!fb) return 4;
          if (fb.has_disagree) return 1;
          if (fb.has_agree) return 2;
          if (fb.has_notes) return 3;
          return 4;
        };
        const comparison = getOrder(aFB) - getOrder(bFB);
        return sortConfig.direction === 'asc' ? comparison : -comparison;
      }
      
      if (sortConfig.key === 'feedback_count') {
        const aFB = feedbackMap.get(a.case_id);
        const bFB = feedbackMap.get(b.case_id);
        const aCount = aFB?.feedback_count || 0;
        const bCount = bFB?.feedback_count || 0;
        return sortConfig.direction === 'asc' ? aCount - bCount : bCount - aCount;
      }
      
      // Handle CPT codes - sort by count
      if (sortConfig.key === 'cpt_codes') {
        const aCount = getCptCodes(a).length;
        const bCount = getCptCodes(b).length;
        return sortConfig.direction === 'asc' ? aCount - bCount : bCount - aCount;
      }
      
      // Handle ICD codes - sort by count
      if (sortConfig.key === 'icd_codes') {
        const aCount = getIcdCodes(a).length;
        const bCount = getIcdCodes(b).length;
        return sortConfig.direction === 'asc' ? aCount - bCount : bCount - aCount;
      }
      
      // Handle added codes flag - sort by has added (true first when desc)
      if (sortConfig.key === 'added_codes') {
        const aHas = hasAddedCodes(a) ? 1 : 0;
        const bHas = hasAddedCodes(b) ? 1 : 0;
        return sortConfig.direction === 'asc' ? aHas - bHas : bHas - aHas;
      }
      
      // Handle constitutional flag - sort by is_constitutional_case (true first when desc)
      if (sortConfig.key === 'is_constitutional_case') {
        const aIs = a.is_constitutional_case ? 1 : 0;
        const bIs = b.is_constitutional_case ? 1 : 0;
        return sortConfig.direction === 'asc' ? aIs - bIs : bIs - aIs;
      }

      const aVal = getValue(a, sortConfig.key);
      const bVal = getValue(b, sortConfig.key);

      if (aVal === bVal) return 0;
      if (aVal === null || aVal === undefined) return 1;
      if (bVal === null || bVal === undefined) return -1;

      let comparison = 0;
      if (typeof aVal === 'string' && typeof bVal === 'string') {
        comparison = aVal.localeCompare(bVal);
      } else {
        comparison = aVal < bVal ? -1 : 1;
      }

      return sortConfig.direction === 'asc' ? comparison : -comparison;
    });
    return sorted;
  }, [upstreamFilteredCases, sortConfig, feedbackMap]);

  // Ordered and visible columns
  const orderedVisibleColumns = useMemo(() => {
    return columnOrder
      .filter(key => visibleColumns.has(key))
      .map(key => allColumns.find(c => c.key === key))
      .filter(Boolean);
  }, [columnOrder, visibleColumns, allColumns]);

  // Pagination
  const totalPages = Math.max(1, Math.ceil(sortedCases.length / PAGE_SIZE));
  const paginatedCases = useMemo(() => {
    const start = (currentPage - 1) * PAGE_SIZE;
    return sortedCases.slice(start, start + PAGE_SIZE);
  }, [sortedCases, currentPage]);

  // Reset to page 1 when data changes
  React.useEffect(() => {
    setCurrentPage(1);
  }, [sortedCases.length]);

  // Average scores
  const averageScores = useMemo(() => {
    if (!sortedCases || sortedCases.length === 0) {
      return { total: 0, cpt: 0, icd: 0, mod: 0 };
    }
    const sum = sortedCases.reduce((acc, c) => ({
      total: acc.total + (c.total_rubric_points || 0),
      cpt: acc.cpt + (c.cpt_rubric_points || 0),
      icd: acc.icd + (c.icd_rubric_points || 0),
      mod: acc.mod + (c.modifier_rubric_points || 0)
    }), { total: 0, cpt: 0, icd: 0, mod: 0 });
    const n = sortedCases.length;
    return {
      total: (sum.total / n).toFixed(2),
      cpt: (sum.cpt / n).toFixed(2),
      icd: (sum.icd / n).toFixed(2),
      mod: (sum.mod / n).toFixed(2)
    };
  }, [sortedCases]);

  const handleSort = (key) => {
    let direction = 'asc';
    if (sortConfig.key === key && sortConfig.direction === 'asc') {
      direction = 'desc';
    }
    setSortConfig({ key, direction });
  };

  const toggleColumn = (key) => {
    const newSet = new Set(visibleColumns);
    if (newSet.has(key)) {
      newSet.delete(key);
    } else {
      newSet.add(key);
    }
    setVisibleColumns(newSet);
  };

  // Column reordering handlers
  const handleDragStart = (e, key) => {
    setDraggedColumn(key);
    e.dataTransfer.effectAllowed = 'move';
    e.dataTransfer.setData('text/plain', key);
  };

  const handleDragOver = (e, targetKey) => {
    e.preventDefault();
    if (!draggedColumn || draggedColumn === targetKey) return;

    const newOrder = [...columnOrder];
    const draggedIdx = newOrder.indexOf(draggedColumn);
    const targetIdx = newOrder.indexOf(targetKey);

    newOrder.splice(draggedIdx, 1);
    newOrder.splice(targetIdx, 0, draggedColumn);

    setColumnOrder(newOrder);
  };

  const handleDragEnd = () => {
    setDraggedColumn(null);
  };

  const getValue = (obj, path) => path.split('.').reduce((o, k) => (o || {})[k], obj);

  // No data state
  if (!cases && !isLoading) {
    return (
      <TileWrapper 
        ref={ref}
        style={style}
        className={className}
        title={title}
        accent="purple"
        id={id}
        tileType={CV_TILE_TYPES.CASE_LIST}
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
      accent="purple"
      id={id}
      tileType={CV_TILE_TYPES.CASE_LIST}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={upstreamFilteredCases?.length || 0} 
          outputCount={sortedCases?.length || 0} 
          label="Cases"
          isLoading={isLoading}
          upstreamName="Explorer"
          tileName="Validation Case List"
        />
      }
      actions={
        <Dropdown show={showColumnSettings} onToggle={setShowColumnSettings} align="end">
          <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent">
            <button 
              className="btn-icon-border" 
              onClick={() => setShowColumnSettings(!showColumnSettings)}
            >
              <i className="bi bi-sliders"></i>
            </button>
          </Dropdown.Toggle>

          <Dropdown.Menu 
            className="p-0 shadow border-0" 
            style={{ minWidth: '280px', maxHeight: '400px', overflowY: 'auto' }}
            renderOnMount
          >
            <div className="p-2 bg-light border-bottom d-flex justify-content-between align-items-center">
              <span className="small fw-bold text-uppercase text-muted">Columns</span>
              <span className="small text-muted fst-italic" style={{fontSize: '0.7rem'}}>Drag to reorder</span>
            </div>
            <div className="p-2">
              {columnOrder.map(key => {
                const col = allColumns.find(c => c.key === key);
                if (!col) return null;
                
                return (
                  <div 
                    key={key}
                    draggable
                    onDragStart={(e) => handleDragStart(e, key)}
                    onDragOver={(e) => handleDragOver(e, key)}
                    onDragEnd={handleDragEnd}
                    className={`d-flex align-items-center p-2 rounded mb-1 border ${draggedColumn === key ? 'bg-light opacity-50 border-dashed' : 'bg-white border-light'}`}
                    style={{ cursor: 'grab' }}
                  >
                    <i className="bi bi-grip-vertical text-muted me-2 opacity-50"></i>
                    <Form.Check 
                      type="switch"
                      id={`col-switch-${key}`}
                      label={<span className="small">{col.label}</span>}
                      checked={visibleColumns.has(key)}
                      onChange={() => toggleColumn(key)}
                      className="mb-0 w-100"
                      style={{ cursor: 'pointer' }}
                    />
                  </div>
                );
              })}
            </div>
          </Dropdown.Menu>
        </Dropdown>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column bg-white">
        {isLoading ? (
          <div className="flex-grow-1 d-flex align-items-center justify-content-center">
            <Spinner size="sm" />
          </div>
        ) : (
          <div className="flex-grow-1 d-flex flex-column overflow-hidden">
            {/* Scrollable Table */}
            <div className="flex-grow-1 overflow-auto">
              <Table hover size="sm" className="mb-0" style={{ fontSize: '0.8rem', tableLayout: 'fixed' }}>
                <thead>
                  <tr>
                    {orderedVisibleColumns.map(col => (
                      <th 
                        key={col.key} 
                        className="user-select-none"
                        style={{ 
                          position: 'sticky',
                          top: 0,
                          zIndex: 10,
                          width: col.width,
                          cursor: 'pointer', 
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
                        onClick={() => handleSort(col.key)}
                      >
                        <span className="d-flex align-items-center gap-1">
                          {col.label}
                          {sortConfig.key === col.key && (
                            <i className={`bi bi-caret-${sortConfig.direction === 'asc' ? 'up' : 'down'}-fill`} style={{ fontSize: '0.5rem' }}></i>
                          )}
                        </span>
                      </th>
                    ))}
                    <th style={{ 
                      position: 'sticky',
                      top: 0,
                      zIndex: 10,
                      width: '40px', 
                      backgroundColor: '#fef6f4',
                      borderBottom: '1px solid #e9ecef'
                    }}></th>
                  </tr>
                </thead>
                <tbody>
                  {sortedCases.length === 0 ? (
                    <tr>
                      <td colSpan={orderedVisibleColumns.length + 1} className="text-center text-muted p-3">
                        No cases match selection
                      </td>
                    </tr>
                  ) : (
                    paginatedCases.map(c => (
                      <tr 
                        key={c.case_id} 
                        style={{ cursor: 'pointer' }} 
                        onClick={() => setSelectedCase(c)}
                      >
                        {orderedVisibleColumns.map(col => (
                          <td 
                            key={`${c.case_id}-${col.key}`} 
                            className="text-truncate" 
                            style={{ 
                              width: col.width,
                              maxWidth: col.width,
                              overflow: 'hidden',
                              textOverflow: 'ellipsis',
                              verticalAlign: 'middle'
                            }} 
                            title={
                              col.key === 'severity' ? deriveSeverity(c.total_rubric_points) : 
                              col.key === 'cpt_codes' ? getCptCodes(c).join(', ') :
                              col.key === 'icd_codes' ? getIcdCodes(c).join(', ') :
                              col.key === 'mod_codes' ? getModCodes(c).join(', ') :
                              col.key === 'added_codes' ? (hasAddedCodes(c) ? 'Yes' : 'No') :
                              col.key === 'is_constitutional_case' ? (c.is_constitutional_case ? 'Yes' : 'No') :
                              String(getValue(c, col.key) ?? '')
                            }
                          >
                            {col.key === 'severity' ? getSeverityBadge(c.total_rubric_points) :
                             col.key === 'fingerprint' ? (
                               <QualityFingerprint caseData={c} />
                             ) :
                             col.key === 'total_acceptability' ? (
                               c.total_acceptability ? 
                                 <i className="bi bi-check-circle-fill text-success"></i> : 
                                 <i className="bi bi-x-circle-fill text-danger"></i>
                             ) :
                             col.key === 'cpt_codes' ? (() => {
                               const codes = getCptCodes(c);
                               if (!codes.length) return <span className="text-muted">—</span>;
                               return (
                                 <span 
                                   className="d-flex flex-wrap gap-1" 
                                   style={{ maxWidth: '100%' }}
                                   title={codes.join(', ')}
                                 >
                                   {codes.slice(0, 3).map((code, i) => (
                                     <span 
                                       key={i} 
                                       className="badge bg-light text-dark border" 
                                       style={{ fontSize: '0.6rem', fontWeight: 500 }}
                                     >
                                       {code}
                                     </span>
                                   ))}
                                   {codes.length > 3 && (
                                     <span className="text-muted" style={{ fontSize: '0.6rem' }}>
                                       +{codes.length - 3}
                                     </span>
                                   )}
                                 </span>
                               );
                             })() :
                             col.key === 'icd_codes' ? (() => {
                               const codes = getIcdCodes(c);
                               if (!codes.length) return <span className="text-muted">—</span>;
                               return (
                                 <span 
                                   className="d-flex flex-wrap gap-1" 
                                   style={{ maxWidth: '100%' }}
                                   title={codes.join(', ')}
                                 >
                                   {codes.slice(0, 3).map((code, i) => (
                                     <span 
                                       key={i} 
                                       className="badge bg-light text-dark border" 
                                       style={{ fontSize: '0.6rem', fontWeight: 500 }}
                                     >
                                       {code}
                                     </span>
                                   ))}
                                   {codes.length > 3 && (
                                     <span className="text-muted" style={{ fontSize: '0.6rem' }}>
                                       +{codes.length - 3}
                                     </span>
                                   )}
                                 </span>
                               );
                             })() :
                             col.key === 'mod_codes' ? (() => {
                               const codes = getModCodes(c);
                               if (!codes.length) return <span className="text-muted">—</span>;
                               return (
                                 <span 
                                   className="d-flex flex-wrap gap-1" 
                                   style={{ maxWidth: '100%' }}
                                   title={codes.join(', ')}
                                 >
                                   {codes.slice(0, 3).map((code, i) => (
                                     <span 
                                       key={i} 
                                       className="badge bg-light text-dark border" 
                                       style={{ fontSize: '0.6rem', fontWeight: 500 }}
                                     >
                                       {code}
                                     </span>
                                   ))}
                                   {codes.length > 3 && (
                                     <span className="text-muted" style={{ fontSize: '0.6rem' }}>
                                       +{codes.length - 3}
                                     </span>
                                   )}
                                 </span>
                               );
                             })() :
                             col.key === 'added_codes' ? (() => {
                               const hasAdded = hasAddedCodes(c);
                               return hasAdded ? (
                                 <span 
                                   className="badge" 
                                   style={{ 
                                     fontSize: '0.7rem', 
                                     background: 'rgba(255, 193, 7, 0.1)', 
                                     color: '#856404',
                                     fontWeight: 500,
                                     border: '1px solid rgba(255, 193, 7, 0.4)'
                                   }}
                                 >
                                   <i className="bi bi-plus" style={{ fontSize: '0.65rem' }}></i>
                                 </span>
                               ) : (
                                 <span className="text-muted">—</span>
                               );
                             })() :
                             col.key === 'is_constitutional_case' ? (
                               c.is_constitutional_case ? (
                                 <span 
                                   className="badge" 
                                   style={{ 
                                     fontSize: '0.7rem', 
                                     background: 'rgba(151, 61, 218, 0.08)', 
                                     color: '#973DDA',
                                     fontWeight: 500,
                                     border: '1px solid rgba(151, 61, 218, 0.3)'
                                   }}
                                 >
                                   ✓
                                 </span>
                               ) : (
                                 <span className="text-muted">—</span>
                               )
                             ) :
                             col.key === 'feedback_status' ? (() => {
                               const fb = feedbackMap.get(c.case_id);
                               if (!fb) {
                                 return <span className="text-muted">—</span>;
                               }
                               
                               const { has_agree, has_disagree, has_notes } = fb;
                               
                               // Nothing at all
                               if (!has_agree && !has_disagree && !has_notes) {
                                 return <span className="text-muted">—</span>;
                               }
                               
                               // Disagree takes priority
                               if (has_disagree) {
                                 return (
                                   <span 
                                     className="badge" 
                                     style={{ 
                                       fontSize: '0.7rem', 
                                       background: 'rgba(220, 53, 69, 0.08)', 
                                       color: '#dc3545',
                                       fontWeight: 500,
                                       border: '1px solid rgba(220, 53, 69, 0.3)'
                                     }}
                                   >
                                     <i className="bi bi-x-lg" style={{ fontSize: '0.65rem' }}></i>
                                     {has_notes && <><span style={{ margin: '0 4px', opacity: 0.4 }}>|</span><i className="bi bi-chat-left" style={{ fontSize: '0.6rem' }}></i></>}
                                   </span>
                                 );
                               }
                               
                               // Agree (no disagree)
                               if (has_agree) {
                                 return (
                                   <span 
                                     className="badge" 
                                     style={{ 
                                       fontSize: '0.7rem', 
                                       background: 'rgba(25, 135, 84, 0.08)', 
                                       color: '#198754',
                                       fontWeight: 500,
                                       border: '1px solid rgba(25, 135, 84, 0.3)'
                                     }}
                                   >
                                     <i className="bi bi-check-lg" style={{ fontSize: '0.7rem' }}></i>
                                     {has_notes && <><span style={{ margin: '0 4px', opacity: 0.4 }}>|</span><i className="bi bi-chat-left" style={{ fontSize: '0.6rem' }}></i></>}
                                   </span>
                                 );
                               }
                               
                               // Notes only
                               if (has_notes) {
                                 return (
                                   <span 
                                     className="badge" 
                                     style={{ 
                                       fontSize: '0.7rem', 
                                       background: 'rgba(108, 117, 125, 0.08)', 
                                       color: '#6c757d',
                                       fontWeight: 500,
                                       border: '1px solid rgba(108, 117, 125, 0.25)'
                                     }}
                                   >
                                     <i className="bi bi-chat-left" style={{ fontSize: '0.6rem' }}></i>
                                   </span>
                                 );
                               }
                               
                               return <span className="text-muted">—</span>;
                             })() :
                             col.key === 'feedback_count' ? (() => {
                               const fb = feedbackMap.get(c.case_id);
                               const count = fb?.feedback_count || 0;
                               return count > 0 ? (
                                 <span className="badge bg-secondary" style={{ fontSize: '0.65rem' }}>{count}</span>
                               ) : (
                                 <span className="text-muted">0</span>
                               );
                             })() :
                             col.format ? col.format(getValue(c, col.key)) :
                             getValue(c, col.key)
                            }
                          </td>
                        ))}
                        <td style={{ width: '40px' }}>
                          <i className="bi bi-chevron-right text-muted opacity-25"></i>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </Table>
            </div>
            
            {/* Footer */}
            <div 
              className="d-flex align-items-center justify-content-between flex-shrink-0"
              style={{ 
                height: '32px',
                padding: '0 12px',
                background: '#f8f9fa',
                borderTop: '1px solid #e9ecef',
                fontSize: '11px',
              }}
            >
              {/* Left: Average Scores */}
              <div 
                className="d-flex align-items-center gap-1"
                title={`Average Scores - Total: ${averageScores.total}, CPT: ${averageScores.cpt}, ICD: ${averageScores.icd}, MOD: ${averageScores.mod}`}
                style={{ cursor: 'help' }}
              >
                <i className="bi bi-bar-chart-fill" style={{ color: '#adb5bd', fontSize: '10px' }}></i>
                <span style={{ color: '#6c757d' }}>Avg:</span>
                <span style={{ fontWeight: 600, color: '#212529' }}>{averageScores.total}</span>
                <span style={{ color: '#adb5bd', fontSize: '10px' }}>
                  ({averageScores.cpt}, {averageScores.icd}, {averageScores.mod})
                </span>
              </div>

              {/* Right: Pagination */}
              <div className="d-flex align-items-center gap-2">
                <span style={{ color: '#6c757d' }}>
                  {sortedCases.length} cases
                </span>
                {totalPages > 1 && (
                  <>
                    <span style={{ color: '#dee2e6' }}>|</span>
                    <button 
                      className="btn btn-link p-0 border-0"
                      style={{ fontSize: '11px', color: currentPage > 1 ? '#6c757d' : '#dee2e6' }}
                      disabled={currentPage <= 1}
                      onClick={() => setCurrentPage(p => Math.max(1, p - 1))}
                    >
                      <i className="bi bi-chevron-left"></i>
                    </button>
                    <span style={{ color: '#495057', fontWeight: 500, minWidth: '60px', textAlign: 'center' }}>
                      {currentPage} / {totalPages}
                    </span>
                    <button 
                      className="btn btn-link p-0 border-0"
                      style={{ fontSize: '11px', color: currentPage < totalPages ? '#6c757d' : '#dee2e6' }}
                      disabled={currentPage >= totalPages}
                      onClick={() => setCurrentPage(p => Math.min(totalPages, p + 1))}
                    >
                      <i className="bi bi-chevron-right"></i>
                    </button>
                  </>
                )}
              </div>
            </div>
          </div>
        )}
      </div>
      {children}

      {/* Full-page Validation Case Modal (local copy for customization) */}
      {selectedCase && (
        <ValidationCaseModal 
          show={true}
          onHide={() => setSelectedCase(null)}
          caseData={selectedCase}
        />
      )}
    </TileWrapper>
  );
});

ValidationCaseListTile.displayName = 'ValidationCaseListTile';

export default ValidationCaseListTile;

