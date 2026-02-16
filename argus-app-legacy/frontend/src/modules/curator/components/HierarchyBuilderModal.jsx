/**
 * Hierarchy Builder Modal
 * 
 * Allows users to:
 * - Add/remove columns to the active hierarchy (drag & drop)
 * - Reorder columns via drag-and-drop (live recalculation)
 * - Select/deselect values within each column (sets TRACK for root shift)
 * - Apply the hierarchy and track to context
 * 
 * Uses the gold_argus_curator_hierarchy table for pre-aggregated data.
 * Data is fetched ONCE and stored in CuratorContext for reuse by Sunburst.
 */
import React, { useState, useEffect, useCallback, useMemo } from 'react';
import { Modal, Button, Badge, Spinner } from 'react-bootstrap';
import { useCurator } from '../context/CuratorContext';
import { useHierarchy } from '../api/queries';
import { AVAILABLE_COLUMNS, getColumnDisplayText } from '../constants/columns';

export default function HierarchyBuilderModal({ show, onHide }) {
  const {
    hierarchy: currentHierarchy,
    track: currentTrack,
    rawHierarchyData,
    loadRawHierarchyData,
    setRawDataLoading,
    setRawDataError,
    updateHierarchy,
    updateTrack,
    clearTrack,
  } = useCurator();
  
  // Local state for editing (before Apply)
  const [localHierarchy, setLocalHierarchy] = useState([]);
  const [localTrack, setLocalTrack] = useState({});
  const [draggedIndex, setDraggedIndex] = useState(null);
  
  // Fetch hierarchy data from API (only when modal is shown and data not loaded)
  const shouldFetch = show && !rawHierarchyData.isLoaded && !rawHierarchyData.isLoading;
  const { data: apiData, isLoading: apiLoading, error: apiError } = useHierarchy(
    { level: 0, filters: {} },
    { enabled: shouldFetch }
  );
  
  // Store API data in context when it arrives
  useEffect(() => {
    if (apiLoading) {
      setRawDataLoading(true);
    } else if (apiError) {
      setRawDataError(apiError.message);
    } else if (apiData?.nodes) {
      loadRawHierarchyData(apiData.nodes, apiData.metadata);
    }
  }, [apiData, apiLoading, apiError, loadRawHierarchyData, setRawDataLoading, setRawDataError]);
  
  // Reset local state when modal opens
  useEffect(() => {
    if (show) {
      // Initialize with current hierarchy from context or defaults
      const initialHierarchy = currentHierarchy.length > 0 
        ? currentHierarchy 
        : ['health_system_code', 'service_line', 'automation_category'];
      
      setLocalHierarchy(initialHierarchy);
      setLocalTrack(currentTrack || {});
    }
  }, [show, currentHierarchy, currentTrack]);
  
  // Use data from context (either already loaded or just fetched)
  const nodes = rawHierarchyData.nodes || [];
  const isLoading = rawHierarchyData.isLoading;
  
  // Compute distributions for each tile based on localHierarchy and localTrack
  const tileData = useMemo(() => {
    if (nodes.length === 0 || localHierarchy.length === 0) return {};
    
    const result = {};
    
    localHierarchy.forEach((columnName, tileIndex) => {
      // Build upstream filters (track from previous levels)
      let filteredNodes = nodes;
      
      for (let i = 0; i < tileIndex; i++) {
        const col = localHierarchy[i];
        const selected = localTrack[col];
        if (selected && selected.length > 0) {
          filteredNodes = filteredNodes.filter(node => 
            selected.some(v => String(node[col]).toUpperCase() === String(v).toUpperCase())
          );
        }
      }
      
      // Aggregate for this column
      const distribution = {};
      let totalCases = 0;
      
      filteredNodes.forEach(node => {
        const value = node[columnName];
        if (value && value !== 'null' && value !== 'undefined') {
          const count = node.case_count || 0;
          distribution[value] = (distribution[value] || 0) + count;
          totalCases += count;
        }
      });
      
      // Convert to array and sort
      const data = Object.entries(distribution)
        .map(([value, count]) => ({
          value,
          count,
          percentage: totalCases > 0 ? (count / totalCases * 100) : 0,
        }))
        .sort((a, b) => b.count - a.count);
      
      // Calculate cases after applying this level's track
      const selected = localTrack[columnName] || [];
      const casesAfter = selected.length > 0
        ? data.filter(d => selected.includes(d.value)).reduce((sum, d) => sum + d.count, 0)
        : null;
      
      result[columnName] = {
        data,
        totalCases,
        totalCasesAfter: casesAfter,
      };
    });
    
    return result;
  }, [nodes, localHierarchy, localTrack]);
  
  // Available columns (not in hierarchy)
  const availableColumns = useMemo(() => {
    return AVAILABLE_COLUMNS.filter(
      col => !localHierarchy.includes(col.columnName)
    );
  }, [localHierarchy]);
  
  // Add column to hierarchy
  const handleAddColumn = (columnName) => {
    setLocalHierarchy(prev => [...prev, columnName]);
  };
  
  // Remove column from hierarchy
  const handleRemoveColumn = (columnName) => {
    setLocalHierarchy(prev => prev.filter(c => c !== columnName));
    setLocalTrack(prev => {
      const next = { ...prev };
      delete next[columnName];
      return next;
    });
  };
  
  // Drag and drop handlers
  const handleDragStart = (index) => {
    setDraggedIndex(index);
  };
  
  const handleDragOver = (e, index) => {
    e.preventDefault();
    if (draggedIndex === null || draggedIndex === index) return;
    
    // Reorder
    const newHierarchy = [...localHierarchy];
    const [dragged] = newHierarchy.splice(draggedIndex, 1);
    newHierarchy.splice(index, 0, dragged);
    setLocalHierarchy(newHierarchy);
    setDraggedIndex(index);
  };
  
  const handleDragEnd = () => {
    setDraggedIndex(null);
  };
  
  // Toggle value selection (builds the TRACK)
  const handleToggleValue = (columnName, value) => {
    setLocalTrack(prev => {
      const currentValues = prev[columnName] || [];
      const isSelected = currentValues.includes(value);
      
      return {
        ...prev,
        [columnName]: isSelected
          ? currentValues.filter(v => v !== value)
          : [...currentValues, value],
      };
    });
  };
  
  // Select/deselect all values
  const handleSelectAll = (columnName) => {
    const data = tileData[columnName]?.data || [];
    setLocalTrack(prev => ({
      ...prev,
      [columnName]: data.map(d => d.value),
    }));
  };
  
  const handleClearAll = (columnName) => {
    setLocalTrack(prev => {
      const next = { ...prev };
      delete next[columnName];
      return next;
    });
  };
  
  // Apply changes to context
  const handleApply = () => {
    updateHierarchy(localHierarchy);
    
    // Apply track (only set values that are selected)
    Object.entries(localTrack).forEach(([col, values]) => {
      if (values && values.length > 0) {
        updateTrack(col, values);
      } else {
        updateTrack(col, null);
      }
    });
    
    onHide();
  };
  
  // Calculate total matching cases (after all filters)
  const totalMatchingCases = useMemo(() => {
    if (localHierarchy.length === 0 || nodes.length === 0) return 0;
    
    let filteredNodes = nodes;
    
    // Apply all track filters
    for (const col of localHierarchy) {
      const selected = localTrack[col];
      if (selected && selected.length > 0) {
        filteredNodes = filteredNodes.filter(node => 
          selected.some(v => String(node[col]).toUpperCase() === String(v).toUpperCase())
        );
      }
    }
    
    return filteredNodes.reduce((sum, n) => sum + (n.case_count || 0), 0);
  }, [nodes, localHierarchy, localTrack]);
  
  // Count tracked levels (for info display)
  const trackedLevelCount = useMemo(() => {
    let count = 0;
    for (const col of localHierarchy) {
      if (localTrack[col] && localTrack[col].length > 0) {
        count++;
      } else {
        break; // Only count consecutive from start
      }
    }
    return count;
  }, [localHierarchy, localTrack]);
  
  return (
    <Modal show={show} onHide={onHide} size="xl" scrollable>
      <Modal.Header closeButton>
        <Modal.Title>Hierarchy Builder</Modal.Title>
      </Modal.Header>
      
      <Modal.Body style={{ maxHeight: '60vh', overflowY: 'auto' }}>
        {/* Info Banner */}
        <div className="alert alert-info mb-3 py-2">
          <small>
            <strong>Drag tiles</strong> to reorder. <strong>Click bars</strong> to build a track (filter that shifts the sunburst root).
            {trackedLevelCount > 0 && (
              <span className="ms-2 badge bg-primary">
                {trackedLevelCount} level{trackedLevelCount > 1 ? 's' : ''} tracked
              </span>
            )}
          </small>
        </div>
        
        {/* Tiles Container */}
        <div className="d-flex gap-3 overflow-auto pb-2" style={{ minHeight: 300 }}>
          {isLoading ? (
            <div className="d-flex align-items-center justify-content-center w-100">
              <Spinner animation="border" variant="primary" />
              <span className="ms-2 text-muted">Loading hierarchy data...</span>
            </div>
          ) : (
            <>
              {/* Active Hierarchy Tiles */}
              {localHierarchy.map((columnName, index) => (
                <HierarchyTile
                  key={columnName}
                  index={index}
                  columnName={columnName}
                  data={tileData[columnName]?.data || []}
                  totalCases={tileData[columnName]?.totalCases || 0}
                  totalCasesAfter={tileData[columnName]?.totalCasesAfter}
                  isTracked={index < trackedLevelCount}
                  selectedValues={localTrack[columnName] || []}
                  onToggleValue={(value) => handleToggleValue(columnName, value)}
                  onSelectAll={() => handleSelectAll(columnName)}
                  onClearAll={() => handleClearAll(columnName)}
                  onRemove={() => handleRemoveColumn(columnName)}
                  draggable
                  onDragStart={() => handleDragStart(index)}
                  onDragOver={(e) => handleDragOver(e, index)}
                  onDragEnd={handleDragEnd}
                  isDragging={draggedIndex === index}
                />
              ))}
              
              {/* Add Tile */}
              <AddTileCard
                availableColumns={availableColumns}
                onAdd={handleAddColumn}
              />
            </>
          )}
        </div>
      </Modal.Body>
      
      <Modal.Footer className="justify-content-between">
        <div className="text-muted">
          Matching Cases: <strong>{totalMatchingCases.toLocaleString()}</strong>
          {trackedLevelCount > 0 && (
            <span className="ms-2 text-primary">
              (Sunburst starts at level {trackedLevelCount + 1})
            </span>
          )}
        </div>
        <div>
          <Button variant="secondary" onClick={onHide} className="me-2">
            Cancel
          </Button>
          <Button variant="primary" onClick={handleApply}>
            Apply
          </Button>
        </div>
      </Modal.Footer>
    </Modal>
  );
}


/**
 * Individual hierarchy tile with distribution bars
 */
function HierarchyTile({
  index,
  columnName,
  data,
  totalCases,
  totalCasesAfter,
  isTracked,
  selectedValues,
  onToggleValue,
  onSelectAll,
  onClearAll,
  onRemove,
  draggable,
  onDragStart,
  onDragOver,
  onDragEnd,
  isDragging,
}) {
  const displayText = getColumnDisplayText(columnName);
  const hasSelection = selectedValues.length > 0;
  
  return (
    <div
      className={`card flex-shrink-0 ${isDragging ? 'border-primary bg-light' : ''} ${isTracked ? 'border-primary' : ''}`}
      style={{ width: 280, minWidth: 280 }}
      draggable={draggable}
      onDragStart={onDragStart}
      onDragOver={onDragOver}
      onDragEnd={onDragEnd}
    >
      {/* Header */}
      <div className={`card-header d-flex align-items-center py-2 px-3 ${isTracked ? 'bg-primary bg-opacity-10' : ''}`}>
        <span className="me-2 text-muted" style={{ cursor: 'grab' }} title="Drag to reorder">
          ≡
        </span>
        <span className={`badge me-2 ${isTracked ? 'bg-primary' : 'bg-secondary'}`}>
          {index + 1}
        </span>
        <strong className="flex-grow-1 small">{displayText}</strong>
        <button
          type="button"
          className="btn btn-sm btn-link text-danger p-0"
          onClick={onRemove}
          title="Remove from hierarchy"
        >
          ×
        </button>
      </div>
      
      {/* Info Row */}
      <div className="px-3 py-2 border-bottom bg-light small">
        <div className="d-flex justify-content-between align-items-center">
          <span className={hasSelection ? 'text-primary fw-semibold' : 'text-muted'}>
            {hasSelection ? (isTracked ? 'Tracked' : 'Filter') : 'Explore'}
          </span>
          <span className="text-muted">
            {totalCases.toLocaleString()} cases
            {totalCasesAfter !== null && totalCasesAfter !== undefined && (
              <span className="text-primary ms-1">→ {totalCasesAfter.toLocaleString()}</span>
            )}
          </span>
        </div>
        {hasSelection && (
          <div className="d-flex flex-wrap gap-1 mt-1">
            {selectedValues.slice(0, 3).map(v => (
              <Badge key={v} bg="primary" className="fw-normal" style={{ fontSize: '0.65rem' }}>
                {v}
              </Badge>
            ))}
            {selectedValues.length > 3 && (
              <Badge bg="secondary" className="fw-normal" style={{ fontSize: '0.65rem' }}>
                +{selectedValues.length - 3}
              </Badge>
            )}
          </div>
        )}
      </div>
      
      {/* Distribution Bars */}
      <div className="card-body py-2 px-3 overflow-auto" style={{ maxHeight: 250 }}>
        {data.length === 0 ? (
          <div className="text-muted small text-center py-2">No data available</div>
        ) : (
          <>
            {/* Quick actions */}
            <div className="mb-2 d-flex gap-2">
              <button
                type="button"
                className="btn btn-link btn-sm p-0 text-decoration-none"
                onClick={onSelectAll}
                disabled={selectedValues.length === data.length}
              >
                Select All
              </button>
              <button
                type="button"
                className="btn btn-link btn-sm p-0 text-decoration-none"
                onClick={onClearAll}
                disabled={selectedValues.length === 0}
              >
                Clear
              </button>
            </div>
            
            {/* Bars */}
            {data.slice(0, 15).map(item => (
              <DistributionBar
                key={item.value}
                value={item.value}
                count={item.count}
                percentage={item.percentage}
                maxCount={data[0]?.count || 1}
                isSelected={selectedValues.includes(item.value)}
                onToggle={() => onToggleValue(item.value)}
              />
            ))}
            {data.length > 15 && (
              <div className="small text-muted mt-1">
                +{data.length - 15} more values
              </div>
            )}
          </>
        )}
      </div>
    </div>
  );
}


/**
 * Distribution bar with click to select
 */
function DistributionBar({ value, count, percentage, maxCount, isSelected, onToggle }) {
  const barWidth = (count / maxCount) * 100;
  
  return (
    <div
      className={`distribution-bar-item mb-2 p-2 rounded ${isSelected ? 'bg-primary bg-opacity-10 border border-primary' : 'bg-light'}`}
      style={{ cursor: 'pointer' }}
      onClick={onToggle}
    >
      <div className="d-flex justify-content-between align-items-center mb-1">
        <span className="small fw-semibold text-truncate" style={{ maxWidth: 150 }} title={value}>
          {value || 'N/A'}
        </span>
        <span className="small text-muted">
          {count.toLocaleString()} ({percentage.toFixed(1)}%)
        </span>
      </div>
      <div className="progress" style={{ height: 6 }}>
        <div
          className={`progress-bar ${isSelected ? 'bg-primary' : 'bg-secondary'}`}
          style={{ width: `${barWidth}%` }}
        />
      </div>
    </div>
  );
}


/**
 * Add tile card with dropdown
 */
function AddTileCard({ availableColumns, onAdd }) {
  const [showDropdown, setShowDropdown] = useState(false);
  
  if (availableColumns.length === 0) {
    return null; // No columns left to add
  }
  
  return (
    <div
      className="card flex-shrink-0 border-dashed"
      style={{ width: 200, minWidth: 200, borderStyle: 'dashed' }}
    >
      <div
        className="card-body d-flex flex-column align-items-center justify-content-center text-center"
        style={{ cursor: 'pointer', minHeight: 200 }}
        onClick={() => setShowDropdown(!showDropdown)}
      >
        {!showDropdown ? (
          <>
            <div className="fs-1 text-muted mb-2">+</div>
            <div className="small text-muted">Add Dimension</div>
          </>
        ) : (
          <div className="w-100">
            <div className="small text-muted mb-2">Select column:</div>
            <div className="d-flex flex-column gap-1" style={{ maxHeight: 200, overflowY: 'auto' }}>
              {availableColumns.map(col => (
                <Button
                  key={col.columnName}
                  variant="outline-secondary"
                  size="sm"
                  className="text-start"
                  onClick={(e) => {
                    e.stopPropagation();
                    onAdd(col.columnName);
                    setShowDropdown(false);
                  }}
                >
                  {col.displayText}
                  {col.isTooDetailed && <span className="ms-1 text-warning">⚠</span>}
                </Button>
              ))}
            </div>
            <Button
              variant="link"
              size="sm"
              className="mt-2"
              onClick={(e) => {
                e.stopPropagation();
                setShowDropdown(false);
              }}
            >
              Cancel
            </Button>
          </div>
        )}
      </div>
    </div>
  );
}
