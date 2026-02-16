/**
 * Curator Basket Tile
 * 
 * Final collection of samples before submitting to CQA.
 * Shows sampling conditions as collapsible accordions with cases nested inside.
 * 
 * When "Submit to CQA" is clicked:
 *   1. Updates the JIRA ticket with all selected UCIs per condition
 *   2. Marks the ticket as ready for CQA processing
 * 
 * Structure:
 *   - Condition 1: Radiology (2 cases) [expandable]
 *     └─ UCI-12345, UCI-12346
 *   - Condition 2: Cardiology > OHSU (5 cases) [expandable]
 *     └─ ...
 */
import React, { useState, useMemo } from 'react';
import { Button, Badge, Alert, Table } from 'react-bootstrap';
import TileWrapper from '@/components/layout/TileWrapper';
import { useCurator } from '../context/CuratorContext';
import { useUpdateJiraTicket, useTransitionJiraTicket } from '../api/queries';

export default function CuratorBasketTile({ id, isEditMode }) {
  const [title, setTitle] = useState('Basket');
  const [expandedItems, setExpandedItems] = useState(new Set());
  
  const {
    basket,
    basketSummary,
    removeFromBasket,
    clearBasket,
    toggleCaseLock,
    removeCaseFromBasket,
    loadedTicket,
    samplingConditions,
    buildSamplingConditionsJson,
    mode,
  } = useCurator();
  
  const [submitSuccess, setSubmitSuccess] = useState(false);
  const [submitError, setSubmitError] = useState(null);
  const [lastSubmitCount, setLastSubmitCount] = useState(0); // Track case count for success message
  const updateJiraTicketMutation = useUpdateJiraTicket();
  const transitionTicketMutation = useTransitionJiraTicket();
  
  // Determine if we have a valid ticket to submit to
  // JIRA tickets have ticket_id (e.g., "DSRC-7"), drafts have ticketNumber
  const ticketKey = useMemo(() => {
    if (loadedTicket?.ticket_id) return loadedTicket.ticket_id; // JIRA ticket
    if (loadedTicket?.key) return loadedTicket.key; // Alternative JIRA format
    if (loadedTicket?.ticketNumber) return loadedTicket.ticketNumber; // Local draft
    return null;
  }, [loadedTicket]);
  
  const canSubmit = basket.length > 0 && ticketKey && !loadedTicket?.isLocalDraft;
  
  // Hover state for info bar messages
  const [hoveredButton, setHoveredButton] = useState(null);
  
  // Info bar message based on state
  const infoBarMessage = useMemo(() => {
    // Hover messages take priority
    if (hoveredButton === 'submit') {
      if (!ticketKey) {
        return 'Load or create a JIRA ticket first';
      }
      if (loadedTicket?.isLocalDraft) {
        return 'Save draft to JIRA before submitting';
      }
      if (basket.length === 0) {
        return 'Add cases to the basket first';
      }
      return `Submit ${basketSummary.totalCases.toLocaleString()} cases to ${ticketKey}`;
    }
    
    // Default messages
    if (basket.length === 0) {
      return 'Add samples from the sunburst to submit';
    }
    return `${basket.length} condition${basket.length !== 1 ? 's' : ''} • ${basketSummary.totalCases.toLocaleString()} cases ready`;
  }, [hoveredButton, ticketKey, loadedTicket, basket.length, basketSummary.totalCases]);
  
  // Toggle accordion expansion
  const toggleExpand = (itemId) => {
    setExpandedItems(prev => {
      const next = new Set(prev);
      if (next.has(itemId)) {
        next.delete(itemId);
      } else {
        next.add(itemId);
      }
      return next;
    });
  };
  
  /**
   * Submit to CQA - Finalize the JIRA ticket with all selected UCIs
   * 
   * This updates the JIRA ticket's "Data Set Filters" custom field with:
   * - All sampling conditions
   * - Each condition's selected_ucis populated from basket cases
   */
  const handleSubmit = async () => {
    if (!canSubmit) return;
    
    setSubmitError(null);
    
    try {
      // Build the final conditions with UCIs from basket
      // Merge basket UCIs into sampling conditions
      const finalConditions = samplingConditions.map(condition => {
        // Find matching basket item by condition_id
        const basketItem = basket.find(b => b.condition_id === condition.condition_id);
        
        // Get all case UCIs from the basket item
        const selectedUcis = basketItem?.cases?.map(c => c.uci || c.case_id) || condition.selected_ucis || [];
        
        return {
          condition_id: condition.condition_id,
          filters: condition.filters,
          case_count: basketItem?.cases?.length || condition.case_count,
          selected_ucis: selectedUcis,
          label: condition.label,
        };
      });
      
      // Build the JSON payload for JIRA's custom field
      const samplingConditionsJson = buildSamplingConditionsJson?.() || {
        version: '1.0',
        source: 'argus-curator',
        conditions: finalConditions,
      };
      
      // Override the conditions with our finalized UCIs
      samplingConditionsJson.conditions = finalConditions;
      samplingConditionsJson.finalized_at = new Date().toISOString();
      samplingConditionsJson.total_cases = basket.reduce((sum, item) => sum + (item.cases?.length || 0), 0);
      
      console.log('%c📤 SUBMITTING TO CQA', 'color: #10b981; font-weight: bold', {
        ticketKey,
        totalCases: samplingConditionsJson.total_cases,
        conditions: finalConditions.length,
      });
      
      // Update the JIRA ticket
      await updateJiraTicketMutation.mutateAsync({
        ticketKey,
        data: {
          sampling_conditions: samplingConditionsJson,
        },
      });
      
      // Transition ticket to Staging/Data Acquisition (ready for CQA processing)
      // Try "Staging" first, then fall back to "Data Acquisition" (actual JIRA status name)
      try {
        let transitionResult = await transitionTicketMutation.mutateAsync({
          ticketKey,
          targetStatus: 'Staging',
        });
        
        // If "Staging" didn't work, try "Data Acquisition"
        if (!transitionResult.success) {
          console.log('%c⚠️ "Staging" not found, trying "Data Acquisition"...', 'color: #f59e0b');
          transitionResult = await transitionTicketMutation.mutateAsync({
            ticketKey,
            targetStatus: 'Data Acquisition',
          });
        }
        
        if (transitionResult.success) {
          console.log('%c📋 TRANSITIONED TO DATA ACQUISITION/STAGING', 'color: #8b5cf6; font-weight: bold', transitionResult);
        } else {
          console.log('%c⚠️ Transition to Staging/Data Acquisition not available', 'color: #f59e0b', transitionResult);
        }
      } catch (transitionError) {
        // Don't fail the whole operation if transition fails
        console.warn('Transition to Staging failed:', transitionError);
      }
      
      // Success - save count before clearing basket for success message
      const totalCasesSubmitted = samplingConditionsJson.total_cases;
      setLastSubmitCount(totalCasesSubmitted);
      clearBasket();
      setSubmitSuccess(true);
      setTimeout(() => setSubmitSuccess(false), 5000);
      
    } catch (error) {
      console.error('Failed to submit to CQA:', error);
      setSubmitError(error.message || 'Failed to update JIRA ticket');
    }
  };
  
  return (
    <TileWrapper
      id={id}
      tileType="curator-basket"
      title={title}
      onTitleChange={setTitle}
      accent="purple"
      isEditMode={isEditMode}
    >
      <div className="d-flex flex-column h-100">
        {/* Legend Bar */}
        <div className="tile-legend-bar">
          <span className="legend-stat">
            <span className="legend-value">{basket.length}</span>
            <span className="legend-label">Conditions</span>
          </span>
          <span className="legend-divider">|</span>
          <span className="legend-stat">
            <span className="legend-value">{basketSummary.totalCases.toLocaleString()}</span>
            <span className="legend-label">Cases</span>
          </span>
        </div>
        
        {/* Success Alert */}
        {submitSuccess && (
          <Alert variant="success" className="m-2 py-2 small mb-0">
            <i className="bi bi-check-circle me-2"></i>
            JIRA ticket <strong>{ticketKey}</strong> updated with {lastSubmitCount.toLocaleString()} cases!
          </Alert>
        )}
        
        {/* Error Alert */}
        {submitError && (
          <Alert variant="danger" className="m-2 py-2 small mb-0" dismissible onClose={() => setSubmitError(null)}>
            <i className="bi bi-exclamation-triangle me-2"></i>
            {submitError}
          </Alert>
        )}
        
        {/* Basket Items - Accordion Style */}
        <div className="flex-grow-1 overflow-auto" style={{ minHeight: 0 }}>
          {basket.length === 0 ? (
            <div className="h-100 d-flex align-items-center justify-content-center text-muted p-3">
              <div className="text-center">
                <i className="bi bi-basket2 fs-1 d-block mb-2" style={{ opacity: 0.3 }}></i>
                <p className="small mb-0">
                  No items in basket.
                  <br />
                  Sample cases from the sunburst and add them here.
                </p>
              </div>
            </div>
          ) : (
            <div className="basket-conditions">
              {basket.map(item => (
                <BasketConditionItem
                  key={item.id}
                  item={item}
                  isExpanded={expandedItems.has(item.id)}
                  onToggle={() => toggleExpand(item.id)}
                  onRemove={() => removeFromBasket(item.id)}
                  onToggleCaseLock={(caseId) => toggleCaseLock?.(item.id, caseId)}
                  onRemoveCase={(caseId) => removeCaseFromBasket?.(item.id, caseId)}
                />
              ))}
            </div>
          )}
        </div>
        
        {/* Action Bar - above info bar */}
        {basket.length > 0 && (
          <div className="d-flex gap-2 px-3 py-2 border-top" style={{ backgroundColor: 'rgba(151, 61, 218, 0.03)' }}>
            <Button
              variant="outline-secondary"
              size="sm"
              onClick={clearBasket}
            >
              Clear All
            </Button>
            <Button
              variant="success"
              size="sm"
              className="flex-fill"
              disabled={updateJiraTicketMutation.isPending || !canSubmit}
              onClick={handleSubmit}
              title={canSubmit ? `Update ${ticketKey} with ${basketSummary.totalCases} cases` : ''}
              onMouseEnter={() => setHoveredButton('submit')}
              onMouseLeave={() => setHoveredButton(null)}
            >
              {updateJiraTicketMutation.isPending ? (
                <>
                  <span className="spinner-border spinner-border-sm me-1" role="status"></span>
                  Updating...
                </>
              ) : (
                <>
                  {!canSubmit && <i className="bi bi-exclamation-circle me-1"></i>}
                  Submit to CQA
                </>
              )}
            </Button>
          </div>
        )}
        
        {/* Info Bar */}
        <div className={`tile-info-tooltip-bar ${hoveredButton ? 'info-active' : ''}`}>
          <span className="info-instruction">
            {infoBarMessage}
          </span>
        </div>
      </div>
    </TileWrapper>
  );
}

/**
 * Individual basket condition item with collapsible case list
 */
function BasketConditionItem({ item, isExpanded, onToggle, onRemove, onToggleCaseLock, onRemoveCase }) {
  const cases = item.cases || [];
  const lockedCount = cases.filter(c => c.locked).length;
  
  return (
    <div className="basket-condition-item border-bottom">
      {/* Condition Header (always visible) */}
      <div 
        className="basket-condition-header d-flex align-items-center gap-2 px-3 py-2"
        style={{ 
          backgroundColor: isExpanded ? 'rgba(151, 61, 218, 0.05)' : 'transparent',
          cursor: 'pointer',
        }}
        onClick={onToggle}
      >
        {/* Expand/Collapse Icon */}
        <i 
          className={`bi ${isExpanded ? 'bi-chevron-down' : 'bi-chevron-right'}`}
          style={{ fontSize: '0.75rem', color: '#6b7280', width: 16 }}
        ></i>
        
        {/* Condition Label */}
        <div className="flex-grow-1 d-flex align-items-center gap-2 overflow-hidden">
          <span 
            className="fw-medium text-truncate" 
            style={{ fontSize: '0.8rem', maxWidth: '50%' }}
            title={item.conditionLabel}
          >
            {item.conditionLabel || 'Unknown Condition'}
          </span>
          <Badge 
            bg="secondary" 
            className="fw-normal"
            style={{ fontSize: '0.65rem' }}
          >
            {item.sample_count} {item.sample_count === 1 ? 'case' : 'cases'}
          </Badge>
          {lockedCount > 0 && (
            <span 
              className="d-flex align-items-center gap-1"
              style={{ 
                fontSize: '0.6rem', 
                color: '#d97706',
                background: 'rgba(217, 119, 6, 0.1)',
                padding: '1px 5px',
                borderRadius: '3px',
              }}
              title={`${lockedCount} hand-picked case${lockedCount > 1 ? 's' : ''}`}
            >
              <i className="bi bi-lock-fill" style={{ fontSize: '0.55rem' }}></i>
              {lockedCount}
            </span>
          )}
        </div>
        
        {/* Remove Button */}
        <button
          type="button"
          className="btn btn-sm btn-link text-danger p-0"
          onClick={(e) => {
            e.stopPropagation();
            onRemove();
          }}
          title="Remove condition from basket"
          style={{ fontSize: '1rem', lineHeight: 1 }}
        >
          <i className="bi bi-trash"></i>
        </button>
      </div>
      
      {/* Expanded Case List */}
      {isExpanded && cases.length > 0 && (
        <div 
          className="basket-condition-cases px-3 pb-2"
          style={{ backgroundColor: 'rgba(151, 61, 218, 0.02)' }}
        >
          <Table size="sm" className="mb-0 small" style={{ fontSize: '0.7rem' }}>
            <thead>
              <tr className="text-muted">
                <th style={{ fontWeight: 500, width: 30 }}></th>
                <th style={{ fontWeight: 500 }}>Case ID</th>
                <th style={{ fontWeight: 500 }}>Health Sys</th>
                <th style={{ fontWeight: 500 }}>Service</th>
                <th style={{ fontWeight: 500, width: 30 }}></th>
              </tr>
            </thead>
            <tbody>
              {cases.map((caseItem, idx) => (
                <tr 
                  key={caseItem.case_id || idx}
                  className={caseItem.locked ? 'basket-case-locked-row' : ''}
                >
                  {/* Lock/Unlock toggle */}
                  <td>
                    <button
                      className="basket-case-lock-btn"
                      onClick={() => onToggleCaseLock?.(caseItem.case_id)}
                      title={caseItem.locked ? 'Click to unlock (allow replacement)' : 'Click to lock (hand-pick)'}
                    >
                      <i className={`bi ${caseItem.locked ? 'bi-lock-fill basket-case-locked' : 'bi-unlock basket-case-unlocked'}`}></i>
                    </button>
                  </td>
                  <td className="font-monospace">{caseItem.case_id}</td>
                  <td>{caseItem.health_system_code || '—'}</td>
                  <td>{caseItem.service_line || '—'}</td>
                  {/* Delete case */}
                  <td>
                    <button
                      className="basket-case-lock-btn text-danger"
                      onClick={() => onRemoveCase?.(caseItem.case_id)}
                      title="Remove this case"
                    >
                      <i className="bi bi-x-lg" style={{ fontSize: '0.65rem' }}></i>
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
        </div>
      )}
      
      {/* Empty state for expanded but no cases */}
      {isExpanded && cases.length === 0 && (
        <div 
          className="px-3 pb-2 text-muted small"
          style={{ backgroundColor: 'rgba(151, 61, 218, 0.02)' }}
        >
          No case details available
        </div>
      )}
    </div>
  );
}
