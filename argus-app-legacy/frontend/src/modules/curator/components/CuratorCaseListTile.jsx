/**
 * Curator Case List Tile
 * 
 * Displays cases from:
 * - "Explore sample cases" (instant, from preview_uci_list)
 * - "Fetch 100 cases" (API call with full details)
 * 
 * Features:
 * - Paginated table display
 * - Case selection with checkboxes
 * - "Add to Basket" button for selected cases
 */
import React, { useState, useMemo } from 'react';
import { Table, Form, Button, Badge, Pagination } from 'react-bootstrap';
import TileWrapper from '@/components/layout/TileWrapper';
import { useCurator } from '../context/CuratorContext';
import { getColumnDisplayText } from '../constants/columns';

const PAGE_SIZE = 20;

export default function CuratorCaseListTile({ id, isEditMode }) {
  const [title, setTitle] = useState('Case List');
  const [currentPage, setCurrentPage] = useState(1);
  
  const {
    caseListSource,
    currentCases,
    selectedCaseIds,
    toggleCaseSelection,
    selectAllCases,
    deselectAllCases,
    addToBasket,
    clearCaseList,
  } = useCurator();
  
  // Pagination
  const totalPages = Math.max(1, Math.ceil(currentCases.length / PAGE_SIZE));
  const paginatedCases = useMemo(() => {
    const start = (currentPage - 1) * PAGE_SIZE;
    return currentCases.slice(start, start + PAGE_SIZE);
  }, [currentCases, currentPage]);
  
  // Reset page when cases change
  useMemo(() => {
    setCurrentPage(1);
  }, [caseListSource]);
  
  // Handle add to basket
  const handleAddToBasket = () => {
    if (selectedCaseIds.size === 0) return;
    
    const segment = caseListSource?.segment;
    const selectedCases = currentCases.filter(c => selectedCaseIds.has(c.case_id));
    
    addToBasket({
      health_system_code: segment?.health_system_code || selectedCases[0]?.health_system_code || 'Mixed',
      service_line: segment?.service_line || selectedCases[0]?.service_line || 'Mixed',
      automation_category: segment?.automation_category || selectedCases[0]?.automation_category || 'Mixed',
      sample_count: selectedCases.length,
      case_ids: selectedCases.map(c => c.case_id),
      source: caseListSource?.type,
      segment: segment,
    });
  };
  
  // Build source description
  const getSourceDescription = () => {
    if (!caseListSource) return null;
    
    const segment = caseListSource.segment;
    const isPreview = caseListSource.type === 'sample';
    
    return (
      <div className="d-flex align-items-center gap-2 flex-wrap">
        <Badge bg={isPreview ? 'warning' : 'primary'} className="text-dark">
          {isPreview ? 'Preview' : 'Fetched'}
        </Badge>
        <span className="text-muted">from</span>
        <span className="fw-semibold">{segment?.value || 'Unknown'}</span>
        <span className="text-muted">({segment?.count?.toLocaleString() || '?'} total cases)</span>
      </div>
    );
  };
  
  // All selected on current page?
  const allOnPageSelected = paginatedCases.length > 0 && 
    paginatedCases.every(c => selectedCaseIds.has(c.case_id));
  
  // Toggle all on page
  const handleToggleAllOnPage = () => {
    if (allOnPageSelected) {
      paginatedCases.forEach(c => {
        if (selectedCaseIds.has(c.case_id)) {
          toggleCaseSelection(c.case_id);
        }
      });
    } else {
      paginatedCases.forEach(c => {
        if (!selectedCaseIds.has(c.case_id)) {
          toggleCaseSelection(c.case_id);
        }
      });
    }
  };
  
  return (
    <TileWrapper
      id={id}
      tileType="curator-caselist"
      title={title}
      onTitleChange={setTitle}
      accent="purple"
      isEditMode={isEditMode}
    >
      <div className="d-flex flex-column h-100">
        {/* Legend Bar */}
        <div className="tile-legend-bar">
          <span className="legend-stat">
            <span className="legend-value">{currentCases.length}</span>
            <span className="legend-label">Cases</span>
          </span>
          <span className="legend-divider">|</span>
          <span className="legend-stat">
            <span className="legend-value">{selectedCaseIds.size}</span>
            <span className="legend-label">Selected</span>
          </span>
          {caseListSource && (
            <>
              <span className="legend-divider">|</span>
              <span className="legend-stat">
                <span className="legend-value">{caseListSource.type === 'sample' ? 'Preview' : 'Full'}</span>
                <span className="legend-label">Mode</span>
              </span>
            </>
          )}
        </div>
        
        {/* Content */}
        <div className="flex-grow-1 overflow-auto">
          {currentCases.length === 0 ? (
            <div className="d-flex align-items-center justify-content-center h-100 text-muted">
              <div className="text-center">
                <i className="bi bi-list-ul fs-1 d-block mb-2" style={{ opacity: 0.3 }}></i>
                <div className="small">
                  Right-click a sunburst segment<br />
                  to load cases here
                </div>
              </div>
            </div>
          ) : (
            <>
              {/* Source info */}
              <div className="px-3 py-2 bg-light border-bottom small">
                {getSourceDescription()}
              </div>
              
              {/* Table */}
              <Table hover size="sm" className="mb-0">
                <thead className="sticky-top bg-white">
                  <tr>
                    <th style={{ width: 40 }}>
                      <Form.Check
                        type="checkbox"
                        checked={allOnPageSelected}
                        onChange={handleToggleAllOnPage}
                        title="Select all on page"
                      />
                    </th>
                    <th>Case ID</th>
                    <th>Health System</th>
                    <th>Service Line</th>
                    <th>Automation</th>
                    <th>Status</th>
                  </tr>
                </thead>
                <tbody>
                  {paginatedCases.map((caseItem) => (
                    <tr 
                      key={caseItem.case_id}
                      className={selectedCaseIds.has(caseItem.case_id) ? 'table-primary' : ''}
                    >
                      <td>
                        <Form.Check
                          type="checkbox"
                          checked={selectedCaseIds.has(caseItem.case_id)}
                          onChange={() => toggleCaseSelection(caseItem.case_id)}
                        />
                      </td>
                      <td className="font-monospace small">
                        {caseItem.case_id}
                        {caseItem._isPreview && (
                          <Badge bg="secondary" className="ms-1" style={{ fontSize: '0.6rem' }}>
                            preview
                          </Badge>
                        )}
                      </td>
                      <td>{caseItem.health_system_code || '—'}</td>
                      <td>{caseItem.service_line || '—'}</td>
                      <td>{caseItem.automation_category || '—'}</td>
                      <td>{caseItem.case_status || '—'}</td>
                    </tr>
                  ))}
                </tbody>
              </Table>
              
              {/* Pagination */}
              {totalPages > 1 && (
                <div className="d-flex justify-content-center py-2 border-top">
                  <Pagination size="sm" className="mb-0">
                    <Pagination.First 
                      onClick={() => setCurrentPage(1)}
                      disabled={currentPage === 1}
                    />
                    <Pagination.Prev 
                      onClick={() => setCurrentPage(p => Math.max(1, p - 1))}
                      disabled={currentPage === 1}
                    />
                    <Pagination.Item active>
                      {currentPage} / {totalPages}
                    </Pagination.Item>
                    <Pagination.Next 
                      onClick={() => setCurrentPage(p => Math.min(totalPages, p + 1))}
                      disabled={currentPage === totalPages}
                    />
                    <Pagination.Last 
                      onClick={() => setCurrentPage(totalPages)}
                      disabled={currentPage === totalPages}
                    />
                  </Pagination>
                </div>
              )}
            </>
          )}
        </div>
        
        {/* Info Bar / Actions */}
        <div className="tile-info-tooltip-bar d-flex justify-content-between align-items-center">
          {currentCases.length > 0 ? (
            <>
              <div className="d-flex gap-2">
                <Button 
                  variant="link" 
                  size="sm" 
                  className="p-0 text-decoration-none"
                  onClick={selectAllCases}
                >
                  Select All ({currentCases.length})
                </Button>
                <Button 
                  variant="link" 
                  size="sm" 
                  className="p-0 text-decoration-none text-muted"
                  onClick={deselectAllCases}
                  disabled={selectedCaseIds.size === 0}
                >
                  Clear Selection
                </Button>
              </div>
              <div className="d-flex gap-2">
                <Button
                  variant="outline-secondary"
                  size="sm"
                  onClick={clearCaseList}
                >
                  Clear
                </Button>
                <Button
                  variant="primary"
                  size="sm"
                  onClick={handleAddToBasket}
                  disabled={selectedCaseIds.size === 0}
                >
                  Add to Basket ({selectedCaseIds.size})
                </Button>
              </div>
            </>
          ) : (
            <span className="info-instruction">
              Cases will appear here after sampling from sunburst
            </span>
          )}
        </div>
      </div>
    </TileWrapper>
  );
}
