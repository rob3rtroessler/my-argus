import React, { useMemo, useState, forwardRef, useCallback } from 'react';
import { Table, Spinner, Badge, Button, Dropdown, Form } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';
import DataFlowBadge from '@/components/ui/DataFlowBadge';
import CaseDetailModal from './case-detail/CaseDetailModal';
import QualityFingerprint from './fingerprint/QualityFingerprint';
import TileFilterDropdown from './filters/TileFilterDropdown';

// Hooks & Context
import { useCodingQualitySummary, useRuleComments } from '../api/queries';
import { useCaseFilters } from '../context/CaseFilterContext';
import { TILE_TYPES } from '../constants/tileRegistry';
import { processCaseData } from '../utils/dataProcessor';
import { applyCodeFilters, extractAvailableValues } from '../utils/codeFilterUtils';

// Helper component for display
const CommentCountCell = ({ count }) => {
    if (!count || count === 0) return <span className="text-muted">-</span>;
    return <span className="fw-bold text-muted">{count}</span>;
};

const CaseListTile = forwardRef(({ style, className, id, title = "Case List", isEditMode, onRemove, onTitleChange, cases: externalCases, casesLoading: externalLoading, children, ...gridProps }, ref) => {
  const [searchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');

  // 1. Fetch Data (skip if external cases provided)
  const { data: fetchedCases, isLoading: fetchLoading } = useCodingQualitySummary(ruleId, {
    enabled: !externalCases, // Only fetch if no external cases
  });
  
  // Use external cases if provided, otherwise use fetched
  const rawCases = externalCases ?? fetchedCases;
  const isLoading = externalCases ? (externalLoading ?? false) : fetchLoading;
  
  // Fetch ALL comments for the current rule in one go
  const { data: ruleComments } = useRuleComments(ruleId);

  // Create a lookup map for comment counts: case_id -> count
  const commentCounts = useMemo(() => {
      if (!ruleComments) return {};
      const counts = {};
      ruleComments.forEach(c => {
          if (c.case_id) {
              counts[c.case_id] = (counts[c.case_id] || 0) + 1;
          }
      });
      return counts;
  }, [ruleComments]);

  // 2. Process Data (Derive Metrics)
  const cases = useMemo(() => {
      if (!rawCases) return [];
      return rawCases.map(c => processCaseData(c));
  }, [rawCases]);

  // 3. Consume Filters (Dynamic Wiring)
  const { setFilter, getUpstreamFilters } = useCaseFilters();

  // 4. Local State
  const [selectedCase, setSelectedCase] = useState(null); // For modal
  const [sortConfig, setSortConfig] = useState({ key: 'case_id', direction: 'asc' });
  const [showColumnSettings, setShowColumnSettings] = useState(false);
  const [codeFilters, setCodeFilters] = useState([]); // Local code filters
  const [currentPage, setCurrentPage] = useState(1); // Pagination
  const PAGE_SIZE = 100;

  // Columns Definition - Reorganized and Renamed
  const allColumns = useMemo(() => [
    // Meta
    { key: 'case_id', label: 'Case ID', width: '120px', format: (val) => val && val.length > 10 ? `${val.substring(0, 4)}...${val.substring(val.length - 4)}` : val },
    { key: 'fingerprint', label: 'Fingerprint', width: '120px' }, // New Column
    { key: 'total_new_score', label: 'Score', width: '60px', format: (val) => val?.toFixed(2) },
    { key: 'cpt_new_score', label: 'CPT Score', width: '60px', format: (val) => val?.toFixed(2) },
    { key: 'icd_new_score', label: 'ICD Score', width: '60px', format: (val) => val?.toFixed(2) },
    { key: 'overall_final_category', label: 'Severity', width: '100px' },

    // CPT Metrics (Only Precision and Recall default)
    { key: 'metrics.detail.cpt.precision', label: 'CPT_Prec', width: '60px' },
    { key: 'metrics.detail.cpt.recall', label: 'CPT_Rec', width: '60px' },
    { key: 'metrics.detail.cpt.fp', label: 'CPT_FP', width: '50px' },
    { key: 'metrics.detail.cpt.fn', label: 'CPT_FN', width: '50px' },
    { key: 'metrics.detail.cpt.f1', label: 'CPT_F1', width: '60px' },

    // ICD Metrics (Only Precision and Recall default)
    { key: 'metrics.detail.icd.precision', label: 'ICD_Prec', width: '60px' },
    { key: 'metrics.detail.icd.recall', label: 'ICD_Rec', width: '60px' },
    { key: 'metrics.detail.icd.fp', label: 'ICD_FP', width: '50px' },
    { key: 'metrics.detail.icd.fn', label: 'ICD_FN', width: '50px' },
    { key: 'metrics.detail.icd.f1', label: 'ICD_F1', width: '60px' },
    
    // Modifier Metrics
    { key: 'metrics.detail.modifier.f1', label: 'MOD_F1', width: '60px' },
    { key: 'metrics.detail.modifier.precision', label: 'MOD_Prec', width: '60px' },
    { key: 'metrics.detail.modifier.recall', label: 'MOD_Rec', width: '60px' },
    { key: 'metrics.detail.modifier.tp', label: 'MOD_TP', width: '50px' },
    { key: 'metrics.detail.modifier.fp', label: 'MOD_FP', width: '50px' },
    { key: 'metrics.detail.modifier.fn', label: 'MOD_FN', width: '50px' },

    // Additional/Optional
    { key: 'date_of_service', label: 'DOS', width: '90px' },
    
    // Comments (Last Column)
    { key: 'comment_count', label: <i className="bi bi-chat-left-text"></i>, width: '40px' },
  ], []);

  // Default visible columns - V2
  const [visibleColumns, setVisibleColumns] = useState(new Set([
      'case_id', 'fingerprint', 'total_new_score', 'cpt_new_score', 'icd_new_score', 'overall_final_category', 
      'metrics.detail.cpt.precision', 
      'metrics.detail.icd.precision',
      'comment_count'
  ]));

  // Drag and Drop State for Column Order
  const [columnOrder, setColumnOrder] = useState(allColumns.map(c => c.key));
  const [draggedColumn, setDraggedColumn] = useState(null);

  // 5a. Filter Logic: Cases after upstream filters (IN count)
  const upstreamFilteredCases = useMemo(() => {
    if (!cases) return [];
    let result = cases;

    // Get all active filters from upstream connections
    const upstreamFilters = getUpstreamFilters(id);

    Object.values(upstreamFilters).forEach(filter => {
        if (!filter) return;
        
        // Handle Brush Filter (Range)
        if (filter.min !== undefined && filter.max !== undefined) {
            const { min, max, field } = filter;
            result = result.filter(c => {
                const val = c[field] || 0;
                return val >= min && val <= max;
            });
        }
        // Handle Set of IDs (Case Selection)
        else if (Array.isArray(filter)) {
            if (filter.length > 0 && typeof filter[0] === 'string' && filter[0].includes('|')) {
                const selectedIds = new Set(filter);
                result = result.filter(c => selectedIds.has(c.case_id));
            }
        }
    });

    return result;
  }, [cases, getUpstreamFilters, id]);

  // 5b. Filter Logic: Cases after local code filters (for display & OUT count)
  const filteredCases = useMemo(() => {
    if (codeFilters.length === 0) return upstreamFilteredCases;
    return applyCodeFilters(upstreamFilteredCases, codeFilters);
  }, [upstreamFilteredCases, codeFilters]);

  // 5c. Extract available values for filter autocomplete
  const availableValues = useMemo(() => {
    return extractAvailableValues(upstreamFilteredCases);
  }, [upstreamFilteredCases]);

  // 6. Sort Logic
  const sortedCases = useMemo(() => {
      if (!filteredCases) return [];
      const sorted = [...filteredCases];
      
      const getValue = (obj, path) => path.split('.').reduce((o, k) => (o || {})[k], obj);

      sorted.sort((a, b) => {
          // Special handling for fingerprint sorting (by total errors)
          if (sortConfig.key === 'fingerprint') {
             const getErrorCount = (c) => (c.metrics?.fp || 0) + (c.metrics?.fn || 0);
             const aErr = getErrorCount(a);
             const bErr = getErrorCount(b);
             return sortConfig.direction === 'asc' ? aErr - bErr : bErr - aErr;
          }

          // Special handling for comment_count (uses external lookup)
          if (sortConfig.key === 'comment_count') {
             const aCount = commentCounts[a.case_id] || 0;
             const bCount = commentCounts[b.case_id] || 0;
             return sortConfig.direction === 'asc' ? aCount - bCount : bCount - aCount;
          }

          const aVal = getValue(a, sortConfig.key);
          const bVal = getValue(b, sortConfig.key);

          if (aVal === bVal) return 0;
          
          // Handle null/undefined
          if (aVal === null || aVal === undefined) return 1;
          if (bVal === null || bVal === undefined) return -1;

          // Compare
          let comparison = 0;
          if (typeof aVal === 'string' && typeof bVal === 'string') {
              comparison = aVal.localeCompare(bVal);
          } else {
              comparison = aVal < bVal ? -1 : 1;
          }

          return sortConfig.direction === 'asc' ? comparison : -comparison;
      });
      return sorted;
  }, [filteredCases, sortConfig, commentCounts]);

  // Ordered and Visible Columns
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

  // Average Scores (for footer)
  const averageScores = useMemo(() => {
      if (!sortedCases || sortedCases.length === 0) {
          return { total: 0, cpt: 0, icd: 0, mod: 0 };
      }
      const sum = sortedCases.reduce((acc, c) => ({
          total: acc.total + (c.total_new_score || 0),
          cpt: acc.cpt + (c.cpt_new_score || 0),
          icd: acc.icd + (c.icd_new_score || 0),
          mod: acc.mod + (c.modifier_new_score || 0)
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

  // Column Reordering Handlers
  const handleDragStart = (e, key) => {
      setDraggedColumn(key);
      e.dataTransfer.effectAllowed = 'move';
      // Required for Firefox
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

  const getSeverityBadge = (severity) => {
    const map = {
        '0_IDEAL': '#28a745',
        '1_LOW': '#17a2b8',
        '2_MEDIUM': '#ffc107',
        '3_HIGH': '#fd7e14',
        '5_CRITICAL': '#dc3545'
    };
    const bg = map[severity] || '#6c757d';
    // Use standard badge but with custom background color to ensure consistency
    return <span className="badge fw-normal" style={{ backgroundColor: bg, color: severity === '2_MEDIUM' ? '#212529' : '#fff' }}>{severity?.replace(/^\d_/, '')}</span>;
  };

  const getValue = (obj, path) => path.split('.').reduce((o, k) => (o || {})[k], obj);

  if (!ruleId) {
    return (
     <TileWrapper 
       ref={ref}
       style={style}
       className={className}
       title={title}
       accent="purple"
       id={id}
       tileType={TILE_TYPES.CASE_LIST}
       isEditMode={isEditMode}
       onRemove={onRemove}
       onTitleChange={onTitleChange}
       {...gridProps}
     >
       <div className="h-100 d-flex align-items-center justify-content-center text-muted">Select a rule to view cases.</div>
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
      tileType={TILE_TYPES.CASE_LIST}
      isEditMode={isEditMode}
      onRemove={onRemove}
      onTitleChange={onTitleChange}
      badge={
        <DataFlowBadge 
          inputCount={upstreamFilteredCases?.length || 0} 
          outputCount={sortedCases?.length || 0} 
          label="Cases"
          isLoading={isLoading}
          upstreamName="Upstream Tiles"
          tileName="Case List"
          onClearOut={codeFilters.length > 0 ? () => setCodeFilters([]) : null}
        />
      }
      actions={
          <>
              {/* Code Filter Dropdown */}
              <TileFilterDropdown 
                  filters={codeFilters}
                  onFiltersChange={setCodeFilters}
                  onApply={setCodeFilters}
                  onClear={() => setCodeFilters([])}
                  availableValues={availableValues}
              />
              
              {/* Column Settings Dropdown */}
          <Dropdown show={showColumnSettings} onToggle={setShowColumnSettings} align="end">
              <Dropdown.Toggle as="div" bsPrefix="custom-dropdown-toggle" className="p-0 border-0 bg-transparent" id="col-settings-dropdown">
                 <button className="btn-icon-border" onClick={() => setShowColumnSettings(!showColumnSettings)}>
                    <i className="bi bi-sliders"></i>
                 </button>
              </Dropdown.Toggle>

              <Dropdown.Menu 
                  className="p-0 shadow border-0" 
                  style={{ minWidth: '300px', maxHeight: '500px', overflowY: 'auto' }}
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
                                      className="mb-0 w-100 pointer-event-none-child"
                                      style={{ cursor: 'pointer' }}
                                  />
                              </div>
                          );
                      })}
                  </div>
              </Dropdown.Menu>
          </Dropdown>
          </>
      }
      {...gridProps}
    >
      <div className="h-100 d-flex flex-column bg-white">
        {isLoading ? (
             <div className="flex-grow-1 d-flex align-items-center justify-content-center"><Spinner size="sm" /></div>
        ) : (
            <div className="flex-grow-1 d-flex flex-column overflow-hidden">
                {/* Scrollable Table with Sticky Header */}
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
                                <tr><td colSpan={orderedVisibleColumns.length + 1} className="text-center text-muted p-3">No cases match criteria</td></tr>
                            ) : (
                                paginatedCases.map(c => (
                                    <tr key={c.case_id} style={{ cursor: 'pointer' }} onClick={() => setSelectedCase(c)}>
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
                                                title={getValue(c, col.key)}
                                            >
                                                {col.key === 'overall_final_category' ? getSeverityBadge(c[col.key]) :
                                                 col.key === 'comment_count' ? (
                                                     <CommentCountCell count={commentCounts[c.case_id] || 0} />
                                                 ) :
                                                 col.key === 'fingerprint' ? (
                                                     <QualityFingerprint caseData={c} />
                                                 ) :
                                                 typeof getValue(c, col.key) === 'number' ? getValue(c, col.key).toFixed(2) :
                                                 getValue(c, col.key)
                                                }
                                            </td>
                                        ))}
                                        <td style={{ width: '40px' }}><i className="bi bi-chevron-right text-muted" style={{visibility: 'hidden'}}></i></td>
                                    </tr>
                                ))
                            )}
                        </tbody>
                    </Table>
                </div>
                
                {/* Footer - Always Visible */}
                <div 
                    className="d-flex align-items-center justify-content-between flex-shrink-0"
                    style={{ 
                        height: '32px',
                        padding: '0 12px',
                        background: '#f8f9fa',
                        borderTop: '1px solid #e9ecef',
                        fontSize: '11px',
                        fontFamily: 'Inter, sans-serif'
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

      {/* Full Case Detail Modal */}
      {selectedCase && (
        <CaseDetailModal 
            show={!!selectedCase}
            onHide={() => setSelectedCase(null)}
            caseData={selectedCase}
        />
      )}
    </TileWrapper>
  );
});

export default CaseListTile;
