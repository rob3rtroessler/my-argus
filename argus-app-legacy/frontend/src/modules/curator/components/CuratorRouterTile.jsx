/**
 * Curator Router Tile
 * 
 * Entry point for curator operations.
 * Tab-style switch between Load and Create modes.
 */
import React, { useState, useMemo, useCallback } from 'react';
import { Modal, Button } from 'react-bootstrap';
import TileWrapper from '@/components/layout/TileWrapper';
import { useCurator } from '../context/CuratorContext';
import { useJiraBoardTickets, useCreateJiraTicket, useUpdateJiraTicket, useTransitionJiraTicket } from '../api/queries';
import LoadTicketModal from './LoadTicketModal';

// Dropdown options for JIRA fields
const REQUEST_REASON_OPTIONS = [
  { value: '', label: 'Select reason...' },
  { value: 'Recall Stage Training Data Collection', label: 'Recall Stage Training Data Collection' },
  { value: 'Precision Stage Training Data Collection', label: 'Precision Stage Training Data Collection' },
  { value: 'Label Sample Assessment', label: 'Label Sample Assessment' },
  { value: 'Pipeline Assessment', label: 'Pipeline Assessment' },
  { value: 'Automation QA', label: 'Automation QA' },
  { value: 'Other', label: 'Other' },
];

const DATA_SOURCE_OPTIONS = [
  { value: '', label: 'Select source...' },
  { value: 'Automate', label: 'Automate' },
  { value: 'Amplify', label: 'Amplify' },
  { value: 'Feedback Loop', label: 'Feedback Loop' },
  { value: 'Historical Billing File', label: 'Historical Billing File' },
  { value: 'External Data Vendor', label: 'External Data Vendor' },
  { value: 'CMX Coding Team', label: 'CMX Coding Team' },
  { value: 'Other', label: 'Other' },
];

export default function CuratorRouterTile({ id, isEditMode }) {
  const [title, setTitle] = useState('Router');
  const [showLoadModal, setShowLoadModal] = useState(false);
  const [activeTab, setActiveTab] = useState('load');
  const [isSaving, setIsSaving] = useState(false);
  const [hoveredButton, setHoveredButton] = useState(null); // 'update' | 'execute' | null
  const [hoveredConditionAction, setHoveredConditionAction] = useState(null); // Condition row hover message
  const [lastSavedAt, setLastSavedAt] = useState(null); // Track when we last saved
  const [showIncompleteWarning, setShowIncompleteWarning] = useState(false); // Confirmation dialog
  
  const {
    isCreateMode,
    generatedTicketNumber,
    loadedTicket,
    initialTicketState, // For dirty comparison
    selectedTicketId,
    enterCreateMode,
    exitCreateMode,
    loadTicket,
    // Ticket title & metadata
    ticketTitle,
    setTicketTitle,
    ticketDescription,
    setTicketDescription,
    requestReason,
    setRequestReason,
    dataSourceType,
    setDataSourceType,
    dateRangeStart,
    setDateRangeStart,
    dateRangeEnd,
    setDateRangeEnd,
    requestedCompletion,
    setRequestedCompletion,
    // Conditions
    samplingConditions,
    globalConditions,
    rowConditions,
    removeSamplingCondition,
    updateSamplingConditionCount,
    clearSamplingConditions,
    // Session & Drafts
    autoSaveSession,
    clearSession,
    saveAsDraft,
    loadDraft,
    markAsSaved,
    // JIRA payload
    buildJiraTicketPayload,
    // Basket (to check if conditions have cases)
    basket,
    // Fetch request (to trigger fetch from Router)
    requestFetchForCondition,
    executeAllConditions,
    isExecutingAll,
    fetchQueue,
    executeAllTotal,
    executeAllCompleted,
  } = useCurator();
  
  // Fetch DSRC tickets (same query as LoadTicketModal - React Query caches it)
  const { data: ticketsData } = useJiraBoardTickets({ boardId: 1176 });
  
  // Compute next ticket number from fetched tickets
  const nextTicketNumber = useMemo(() => {
    if (!ticketsData?.tickets?.length) return null; // Return null while loading
    
    // Extract numbers from ticket IDs (e.g., "DSRC-7" -> 7)
    const numbers = ticketsData.tickets
      .map(t => {
        const match = t.ticket_id?.match(/DSRC-(\d+)/);
        return match ? parseInt(match[1], 10) : 0;
      })
      .filter(n => n > 0);
    
    if (numbers.length === 0) return 'DSRC-1';
    
    const maxNumber = Math.max(...numbers);
    return `DSRC-${maxNumber + 1}`;
  }, [ticketsData]);
  
  // Create/Update/Transition mutations
  const createTicketMutation = useCreateJiraTicket();
  const updateTicketMutation = useUpdateJiraTicket();
  const transitionTicketMutation = useTransitionJiraTicket();
  
  // Current ticket number: use generatedTicketNumber (from draft) or computed nextTicketNumber
  const currentTicketNumber = isCreateMode 
    ? (generatedTicketNumber || nextTicketNumber)
    : (loadedTicket?.ticket_id || selectedTicketId || null);
  
  const handleTabChange = (tab) => {
    // Auto-save session before switching away from Create (doesn't add to Load list)
    if (activeTab === 'create' && tab === 'load') {
      autoSaveSession();
    }
    
    setActiveTab(tab);
    if (tab === 'create') {
      enterCreateMode(); // Will auto-restore session
    } else {
      exitCreateMode();
    }
  };
  
  const handleTicketLoaded = (ticket) => {
    // Check if it's a local draft
    if (ticket.isLocalDraft) {
      loadDraft(ticket);
      setActiveTab('create');
    } else {
      // loadTicket handles parsing all fields including description
      loadTicket(ticket);
    }
    setShowLoadModal(false);
  };
  
  // Check if a condition has cases in the basket
  const conditionHasBasketCases = useCallback((conditionId) => {
    return basket.some(item => item.condition_id === conditionId);
  }, [basket]);
  
  // Handle fetching cases to preview (doesn't add to basket)
  const handleFetchCondition = (condition) => {
    console.log('%c📥 FETCH CONDITION', 'color: #3b82f6; font-weight: bold', condition);
    // Dispatch request to Sunburst tile to fetch cases for this condition
    requestFetchForCondition(condition);
  };
  
  // Handle running condition (fetch + add to basket)
  const handleRunCondition = (condition) => {
    console.log('%c🛒 RUN CONDITION', 'color: #f59e0b; font-weight: bold', condition);
    // Request fetch with autoAddToBasket flag - Sunburst will show loading and add to basket
    requestFetchForCondition(condition, { autoAddToBasket: true });
  };
  
  // Save as Draft (explicit - appears in Load list)
  const handleSaveDraft = () => {
    if (!currentTicketNumber) return;
    saveAsDraft(currentTicketNumber);
    alert(`Draft saved: ${currentTicketNumber}`);
  };
  
  // Validation: Required fields for JIRA ticket creation
  const requiredFieldsMissing = useMemo(() => {
    const missing = [];
    if (!ticketTitle?.trim()) missing.push('Title');
    if (!requestReason) missing.push('Request Reason');
    if (!dataSourceType) missing.push('Data Source');
    return missing;
  }, [ticketTitle, requestReason, dataSourceType]);
  
  const canCreateTicket = requiredFieldsMissing.length === 0 && currentTicketNumber;
  
  // Warning: Fields that should be filled but aren't blocking
  const incompleteWarnings = useMemo(() => {
    const warnings = [];
    if (!dateRangeStart || !dateRangeEnd) {
      warnings.push('Date Range is not specified. Cases cannot be filtered by date of service.');
    }
    if (samplingConditions.length === 0) {
      warnings.push('No sampling conditions defined. The ticket will have no case selection criteria.');
    }
    return warnings;
  }, [dateRangeStart, dateRangeEnd, samplingConditions]);
  
  // Create in JIRA - with validation
  const handleCreateInJira = async (bypassWarning = false) => {
    if (!currentTicketNumber || !canCreateTicket) return;
    
    // Show warning dialog if incomplete (unless bypassed)
    if (!bypassWarning && incompleteWarnings.length > 0) {
      setShowIncompleteWarning(true);
      return;
    }
    
    setShowIncompleteWarning(false);
    setIsSaving(true);
    
    try {
      const payload = buildJiraTicketPayload(''); // TODO: Get user email
      const result = await createTicketMutation.mutateAsync(payload);
      console.log('%c✅ TICKET CREATED', 'color: #10b981; font-weight: bold', result);
      
      // Transition new ticket to Triage immediately
      try {
        const transitionResult = await transitionTicketMutation.mutateAsync({
          ticketKey: result.key,
          targetStatus: 'Triage',
        });
        if (transitionResult.success) {
          console.log('%c📋 TRANSITIONED TO TRIAGE', 'color: #8b5cf6; font-weight: bold', transitionResult);
        }
      } catch (transitionError) {
        // Don't fail the whole operation if transition fails
        console.warn('Transition to Triage failed:', transitionError);
      }
      
      // Delete the local draft now that it's in JIRA
      // (if there was one with this ticket number)
      
      alert(`Ticket ${result.key} created and moved to Triage!`);
    } catch (error) {
      console.error('Failed to create ticket:', error);
      alert(`Failed to create ticket: ${error.message}`);
    } finally {
      setIsSaving(false);
    }
  };
  
  // Update existing ticket in JIRA
  const handleUpdateTicket = async () => {
    if (!currentTicketNumber || isCreateMode) return;
    
    setIsSaving(true);
    
    try {
      const payload = buildJiraTicketPayload(''); // TODO: Get user email
      const result = await updateTicketMutation.mutateAsync({
        ticketKey: currentTicketNumber,
        data: payload,
      });
      console.log('%c✅ TICKET UPDATED', 'color: #10b981; font-weight: bold', result);
      
      // Transition ticket to Triage (if not already there)
      try {
        const transitionResult = await transitionTicketMutation.mutateAsync({
          ticketKey: currentTicketNumber,
          targetStatus: 'Triage',
        });
        if (transitionResult.success) {
          console.log('%c📋 TRANSITIONED TO TRIAGE', 'color: #8b5cf6; font-weight: bold', transitionResult);
        } else {
          console.log('%c⚠️ Transition not available (may already be in Triage or later)', 'color: #f59e0b', transitionResult);
        }
      } catch (transitionError) {
        // Don't fail the whole operation if transition fails
        console.warn('Transition to Triage failed:', transitionError);
      }
      
      // Mark current state as saved - this resets isDirty to false
      markAsSaved();
    } catch (error) {
      console.error('Failed to update ticket:', error);
      alert(`Failed to update ticket: ${error.message}`);
    } finally {
      setIsSaving(false);
    }
  };
  
  // Execute All conditions - runs each condition sequentially
  const handleExecuteAll = useCallback(() => {
    if (samplingConditions.length === 0) return;
    executeAllConditions(samplingConditions);
  }, [samplingConditions, executeAllConditions]);
  
  // Start new (reset create mode)
  const handleStartNew = () => {
    // Clear session and reset all fields
    clearSession();
    setTicketTitle('');
    setTicketDescription('');
    setRequestReason('');
    setDataSourceType('');
    setDateRangeStart('');
    setDateRangeEnd('');
    clearSamplingConditions();
    console.log('%c✨ STARTED NEW', 'color: #8b5cf6; font-weight: bold');
  };
  
  const globalConditionEntries = Object.entries(globalConditions || {});
  const hasContent = samplingConditions.length > 0 || ticketDescription || requestReason || dataSourceType;
  
  // Track if loaded ticket has unsaved changes
  // Compare current state with initialTicketState stored when ticket was loaded
  const isDirty = useMemo(() => {
    if (!loadedTicket || isCreateMode || !initialTicketState) return false;
    
    // Compare current values with initial loaded values
    if (ticketTitle !== initialTicketState.title) return true;
    if (ticketDescription !== initialTicketState.description) return true;
    if (requestReason !== initialTicketState.requestReason) return true;
    if (dataSourceType !== initialTicketState.dataSourceType) return true;
    if (dateRangeStart !== initialTicketState.dateRangeStart) return true;
    if (dateRangeEnd !== initialTicketState.dateRangeEnd) return true;
    
    // Compare conditions - serialize and compare
    const currentConditionsJson = JSON.stringify(samplingConditions.map(c => ({
      condition_id: c.condition_id,
      filters: c.filters,
      case_count: c.case_count,
      selected_ucis: c.selected_ucis,
    })));
    
    if (currentConditionsJson !== initialTicketState.conditionsJson) return true;
    
    return false;
  }, [loadedTicket, isCreateMode, initialTicketState, ticketTitle, ticketDescription, requestReason, dataSourceType, dateRangeStart, dateRangeEnd, samplingConditions]);
  
  // Info bar message based on hover state
  const infoBarMessage = useMemo(() => {
    // Executing all conditions takes priority
    if (isExecutingAll) {
      return `⏳ Executing conditions... ${executeAllCompleted}/${executeAllTotal} completed`;
    }
    
    // Condition row action hover takes priority
    if (hoveredConditionAction) {
      return hoveredConditionAction;
    }
    if (hoveredButton === 'update') {
      if (isDirty) {
        return '⚡ You have unsaved changes. Click to update the ticket in JIRA.';
      }
      return 'No changes to save. Modify fields above to enable.';
    }
    if (hoveredButton === 'execute') {
      if (samplingConditions.length === 0) {
        return 'Add sampling conditions via the sunburst to enable execution.';
      }
      if (isDirty && !isCreateMode) {
        return '⚠️ Save your changes to JIRA before executing conditions.';
      }
      if (isCreateMode) {
        return '⚠️ Create the ticket in JIRA first before executing conditions.';
      }
      return '✓ Ready to execute all conditions and add cases to basket.';
    }
    // Default messages
    if (activeTab === 'create') {
      if (requiredFieldsMissing.length > 0) {
        return `Required: ${requiredFieldsMissing.join(', ')}`;
      }
      return 'Add conditions via sunburst, then create in JIRA';
    }
    if (isDirty) {
      return `Editing ${currentTicketNumber} • unsaved changes`;
    }
    return currentTicketNumber 
      ? `Working on ${currentTicketNumber}`
      : 'Select a ticket to begin';
  }, [hoveredButton, hoveredConditionAction, isDirty, isCreateMode, activeTab, currentTicketNumber, samplingConditions.length, isExecutingAll, executeAllCompleted, executeAllTotal]);
  
  // Can we execute? Must have conditions AND (be saved OR be in create mode with ticket created)
  const canExecute = samplingConditions.length > 0 && !isDirty && !isCreateMode;

  return (
    <TileWrapper
      id={id}
      tileType="curator-router"
      title={title}
      onTitleChange={setTitle}
      accent="purple"
      isEditMode={isEditMode}
    >
      <div className="d-flex flex-column h-100">
        {/* Tabs */}
        <div className="router-tabs">
          <button
            className={`router-tab ${activeTab === 'load' ? 'active' : ''}`}
            onClick={() => handleTabChange('load')}
          >
            Load & Revise
          </button>
          <button
            className={`router-tab ${activeTab === 'create' ? 'active' : ''}`}
            onClick={() => handleTabChange('create')}
          >
            Explore & Create
          </button>
        </div>
        
        {/* Content */}
        <div className="flex-grow-1 overflow-auto p-3">
          {/* Ticket Number - Unified field with action */}
          <div className="mb-3">
            <div className="router-label">Ticket</div>
            <div className="router-ticket-field">
              <span className={`router-ticket-value ${activeTab === 'create' ? 'is-new' : ''}`}>
                {activeTab === 'load' 
                  ? (currentTicketNumber || 'No ticket selected')
                  : (generatedTicketNumber || nextTicketNumber || '—')
                }
              </span>
              <button 
                className="router-ticket-action"
                onClick={() => activeTab === 'load' ? setShowLoadModal(true) : handleStartNew()}
                title={activeTab === 'load' ? 'Open different ticket' : 'Start new'}
              >
                <i className={`bi ${activeTab === 'load' ? 'bi-folder2-open' : 'bi-file-earmark-plus'}`}></i>
              </button>
            </div>
          </div>
          
          {/* Title */}
          <div className="mb-3">
            <div className="router-label">Title</div>
            <input
              type="text"
              className="router-title"
              placeholder="Enter ticket title..."
              value={ticketTitle}
              onChange={(e) => setTicketTitle(e.target.value)}
            />
          </div>
          
          {/* Description */}
          <div className="mb-3">
            <div className="router-label">Description</div>
            <textarea
              className="router-description"
              placeholder="Add a description (optional)..."
              value={ticketDescription}
              onChange={(e) => setTicketDescription(e.target.value)}
            />
          </div>
          
          {/* Request Reason */}
          <div className="mb-3">
            <div className="router-label">Request Reason</div>
            <select
              className="router-select"
              value={requestReason}
              onChange={(e) => setRequestReason(e.target.value)}
            >
              {REQUEST_REASON_OPTIONS.map(opt => (
                <option key={opt.value} value={opt.value}>{opt.label}</option>
              ))}
            </select>
          </div>
          
          {/* Data Source Type */}
          <div className="mb-3">
            <div className="router-label">Data Source</div>
            <select
              className="router-select"
              value={dataSourceType}
              onChange={(e) => setDataSourceType(e.target.value)}
            >
              {DATA_SOURCE_OPTIONS.map(opt => (
                <option key={opt.value} value={opt.value}>{opt.label}</option>
              ))}
            </select>
          </div>
          
          {/* Date Range - separate field */}
          <div className="mb-3">
            <div className="router-label">Date Range</div>
            <div className="router-date-range">
              <input
                type="date"
                className="router-date-input"
                value={dateRangeStart}
                onChange={(e) => setDateRangeStart(e.target.value)}
              />
              <span className="router-date-separator">to</span>
              <input
                type="date"
                className="router-date-input"
                value={dateRangeEnd}
                onChange={(e) => setDateRangeEnd(e.target.value)}
              />
            </div>
          </div>
          
          {/* Global Conditions (auto-extracted common filters) */}
          {globalConditionEntries.length > 0 && (
            <div className="mb-3">
              <div className="router-label">Global Conditions</div>
              <div className="router-global-conditions">
                <div className="router-global-filters">
                  {globalConditionEntries.map(([col, val]) => (
                    <span key={col} className="router-global-pill" title={col}>
                      {col.replace(/_/g, ' ')}: <strong>{val}</strong>
                    </span>
                  ))}
                </div>
              </div>
            </div>
          )}
          
          {/* Sampling Conditions (row-specific) */}
          <div>
            <div className="router-label">
              Sampling Conditions
              {samplingConditions.length > 0 && (
                <span className="ms-2 text-muted small">
                  ({samplingConditions.reduce((s, c) => s + (c.case_count || 0), 0)} total)
                </span>
              )}
            </div>
            
            <div className="router-conditions">
              {rowConditions.length === 0 ? (
                <div className="router-conditions-empty">
                  {activeTab === 'create' 
                    ? 'Right-click sunburst to add'
                    : 'No conditions'}
                </div>
              ) : (
                rowConditions.map((condition) => (
                  <ConditionRow 
                    key={condition.condition_id} 
                    condition={condition}
                    onRemove={() => removeSamplingCondition(condition.condition_id)}
                    onUpdateCount={(count) => updateSamplingConditionCount(condition.condition_id, count)}
                    onFetch={() => handleFetchCondition(condition)}
                    onRun={() => handleRunCondition(condition)}
                    hasBasketCases={conditionHasBasketCases(condition.condition_id)}
                    onHoverAction={setHoveredConditionAction}
                  />
                ))
              )}
            </div>
          </div>
          
          {/* Footer Actions */}
          {hasContent && (
            <div className="router-footer">
              {isCreateMode ? (
                // CREATE MODE: 3 buttons
                <>
                  <button 
                    className="btn btn-outline-secondary btn-sm"
                    onClick={handleSaveDraft}
                    disabled={!currentTicketNumber}
                    title="Save draft locally"
                  >
                    Save Draft
                  </button>
                  <button 
                    className="btn btn-outline-primary btn-sm"
                    onClick={() => handleCreateInJira(false)}
                    disabled={isSaving || !canCreateTicket}
                    title={!canCreateTicket && requiredFieldsMissing.length > 0 
                      ? `Required: ${requiredFieldsMissing.join(', ')}` 
                      : 'Create ticket in JIRA'}
                  >
                    {isSaving ? (
                      <>
                        <span className="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>
                        Creating...
                      </>
                    ) : (
                      'Create in JIRA'
                    )}
                  </button>
                  <button 
                    className="btn btn-sm flex-fill" 
                    style={{
                      background: isExecutingAll ? '#973DDA' : 'transparent',
                      border: '1px solid #973DDA',
                      color: isExecutingAll ? '#fff' : '#973DDA'
                    }}
                    onClick={() => {
                      if (samplingConditions.length === 0 || !currentTicketNumber || isExecutingAll) return;
                      handleExecuteAll();
                    }}
                    disabled={isExecutingAll}
                    onMouseEnter={() => setHoveredButton('execute')}
                    onMouseLeave={() => setHoveredButton(null)}
                  >
                    {isExecutingAll ? (
                      <>
                        <span className="spinner-border spinner-border-sm me-1" role="status"></span>
                        {executeAllCompleted}/{executeAllTotal}
                      </>
                    ) : (
                      <>
                        {(samplingConditions.length === 0 || !currentTicketNumber) && (
                          <i className="bi bi-exclamation-circle me-1"></i>
                        )}
                        Execute All
                      </>
                    )}
                  </button>
                </>
              ) : (
                // LOAD MODE: Different buttons based on draft vs JIRA ticket
                <>
                  {loadedTicket?.isLocalDraft ? (
                    // Local draft: Save to JIRA (creates new)
                    <button 
                      className="btn btn-outline-primary btn-sm flex-fill"
                      onClick={() => handleCreateInJira(false)}
                      disabled={isSaving || !canCreateTicket}
                      title={!canCreateTicket && requiredFieldsMissing.length > 0 
                        ? `Required: ${requiredFieldsMissing.join(', ')}` 
                        : 'Create ticket in JIRA'}
                      onMouseEnter={() => setHoveredButton('update')}
                      onMouseLeave={() => setHoveredButton(null)}
                    >
                      {isSaving ? (
                        <>
                          <span className="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>
                          Creating...
                        </>
                      ) : (
                        'Save to JIRA'
                      )}
                    </button>
                  ) : (
                    // JIRA ticket: Update existing - highlight when dirty
                    <button 
                      className={`btn btn-sm flex-fill ${isDirty ? 'router-btn-gold' : 'btn-outline-secondary'}`}
                      onClick={handleUpdateTicket}
                      disabled={isSaving || !currentTicketNumber || !isDirty}
                      title={isDirty ? 'You have unsaved changes' : 'No changes to save'}
                      onMouseEnter={() => setHoveredButton('update')}
                      onMouseLeave={() => setHoveredButton(null)}
                    >
                      {isSaving ? (
                        <>
                          <span className="spinner-border spinner-border-sm me-1" role="status" aria-hidden="true"></span>
                          Updating...
                        </>
                      ) : isDirty ? (
                        <>
                          <i className="bi bi-exclamation-circle me-1"></i>
                          Update JIRA
                        </>
                      ) : (
                        'Update JIRA'
                      )}
                    </button>
                  )}
                  <button 
                    className="btn btn-sm flex-fill" 
                    style={{
                      background: isExecutingAll ? '#973DDA' : 'transparent',
                      border: '1px solid #973DDA',
                      color: isExecutingAll ? '#fff' : '#973DDA'
                    }}
                    onClick={() => {
                      if (!canExecute || isExecutingAll) return;
                      handleExecuteAll();
                    }}
                    disabled={isExecutingAll}
                    onMouseEnter={() => setHoveredButton('execute')}
                    onMouseLeave={() => setHoveredButton(null)}
                  >
                    {isExecutingAll ? (
                      <>
                        <span className="spinner-border spinner-border-sm me-1" role="status"></span>
                        {executeAllCompleted}/{executeAllTotal}
                      </>
                    ) : (
                      <>
                        {!canExecute && <i className="bi bi-exclamation-circle me-1"></i>}
                        Execute All
                      </>
                    )}
                  </button>
                </>
              )}
            </div>
          )}
        </div>
        
        {/* Info Bar */}
        <div className={`tile-info-tooltip-bar ${hoveredButton || hoveredConditionAction ? 'info-active' : ''} ${isDirty && !isCreateMode ? 'info-warning' : ''}`}>
          <span className="info-instruction">
            {infoBarMessage}
          </span>
        </div>
      </div>
      
      <LoadTicketModal
        show={showLoadModal}
        onHide={() => setShowLoadModal(false)}
        onSelectTicket={handleTicketLoaded}
      />
      
      {/* Incomplete Ticket Warning Dialog */}
      <Modal 
        show={showIncompleteWarning} 
        onHide={() => setShowIncompleteWarning(false)}
        centered
        size="md"
      >
        <Modal.Header 
          closeButton 
          style={{ 
            backgroundColor: '#fef3cd', 
            borderBottom: '1px solid #ffc107',
            padding: '12px 16px'
          }}
        >
          <Modal.Title style={{ fontSize: '0.95rem', fontWeight: 600, color: '#856404' }}>
            <i className="bi bi-exclamation-triangle me-2"></i>
            Incomplete Request Configuration
          </Modal.Title>
        </Modal.Header>
        <Modal.Body style={{ padding: '20px' }}>
          <p style={{ fontSize: '0.85rem', color: '#495057', marginBottom: '16px' }}>
            The following items are not configured. While not required, they may impact 
            the ability to fulfill this data sourcing request:
          </p>
          <ul style={{ fontSize: '0.85rem', color: '#6c757d', marginBottom: '20px', paddingLeft: '20px' }}>
            {incompleteWarnings.map((warning, i) => (
              <li key={i} style={{ marginBottom: '8px' }}>{warning}</li>
            ))}
          </ul>
          <p style={{ fontSize: '0.8rem', color: '#6c757d', fontStyle: 'italic', marginBottom: 0 }}>
            You can proceed with ticket creation, but the request may require additional 
            information before cases can be sampled.
          </p>
        </Modal.Body>
        <Modal.Footer style={{ borderTop: '1px solid #e9ecef', padding: '12px 16px' }}>
          <Button 
            variant="outline-secondary" 
            size="sm"
            onClick={() => setShowIncompleteWarning(false)}
          >
            Go Back & Complete
          </Button>
          <Button 
            variant="warning" 
            size="sm"
            onClick={() => handleCreateInJira(true)}
            disabled={isSaving}
          >
            {isSaving ? (
              <>
                <span className="spinner-border spinner-border-sm me-1" role="status"></span>
                Creating...
              </>
            ) : (
              'Proceed Anyway'
            )}
          </Button>
        </Modal.Footer>
      </Modal>
    </TileWrapper>
  );
}

/**
 * Condition row: Uses displayFilters (non-global filters only)
 * Format: [OHSU] [XRAY]  50 (2🔒)  |🗑|⬇|🛒|
 * 
 * Buttons:
 *   - Trash: Delete condition (disabled if has cases in basket)
 *   - Database-down: Fetch/preview cases from database
 *   - Cart-check: Fetch and send directly to basket
 */
function ConditionRow({ condition, onRemove, onUpdateCount, onFetch, onRun, hasBasketCases, onHoverAction }) {
  const [editing, setEditing] = useState(false);
  const [tempCount, setTempCount] = useState(condition.case_count);
  
  // Use displayFilters (excludes global conditions)
  const { displayFilters, case_count, selected_ucis } = condition;
  const filterEntries = Object.entries(displayFilters || {}).filter(([_, v]) => v);
  const lockedCount = selected_ucis?.length || 0;
  
  const abbreviate = (val) => val?.length > 8 ? val.slice(0, 7) + '…' : val || '—';
  
  const commitCount = () => {
    setEditing(false);
    const newCount = Math.max(lockedCount, tempCount); // Can't go below locked count
    if (newCount !== case_count) onUpdateCount(newCount);
  };
  
  const handleKeyDown = (e) => {
    if (e.key === 'Enter') e.target.blur();
    if (e.key === 'Escape') { setTempCount(case_count); setEditing(false); }
  };
  
  return (
    <div className="router-condition">
      <div className="router-condition-content">
        {/* Pills (only varying filters) */}
        <div className="router-pills">
          {filterEntries.length > 0 ? (
            filterEntries.map(([col, val]) => (
              <span key={col} className="router-pill" title={`${col}: ${val}`}>
                {abbreviate(val)}
              </span>
            ))
          ) : (
            <span className="router-pill all">All</span>
          )}
        </div>
        
        {/* Count + Locked indicator */}
        <div className="d-flex align-items-center gap-1">
          {editing ? (
            <input
              type="number"
              className="router-count-input"
              value={tempCount}
              onChange={(e) => setTempCount(Math.max(lockedCount, parseInt(e.target.value) || lockedCount))}
              onBlur={commitCount}
              onKeyDown={handleKeyDown}
              autoFocus
              min={lockedCount || 1}
            />
          ) : (
            <span 
              className="router-count" 
              onClick={() => { setTempCount(case_count); setEditing(true); }}
              title="Click to edit count"
            >
              {case_count}
            </span>
          )}
          {lockedCount > 0 && (
            <span 
              className="router-locked-badge" 
              title={`${lockedCount} hand-picked case${lockedCount > 1 ? 's' : ''} locked`}
            >
              <i className="bi bi-lock-fill"></i>{lockedCount}
            </span>
          )}
        </div>
      </div>
      
      {/* Action buttons */}
      <div className="router-actions">
        <button 
          className="router-action-btn delete" 
          onClick={onRemove} 
          disabled={hasBasketCases}
          onMouseEnter={() => onHoverAction?.(hasBasketCases 
            ? "Can't delete — remove cases from basket first" 
            : "Delete this sampling condition"
          )}
          onMouseLeave={() => onHoverAction?.(null)}
        >
          <i className="bi bi-trash3"></i>
        </button>
        <button 
          className="router-action-btn fetch" 
          onClick={onFetch}
          onMouseEnter={() => {
            const toFetch = case_count - lockedCount;
            if (toFetch <= 0) {
              onHoverAction?.(`✓ Condition fulfilled (${lockedCount}/${case_count} locked)`);
            } else if (lockedCount > 0) {
              onHoverAction?.(`Preview ${toFetch} cases from database (${lockedCount} already locked)`);
            } else {
              onHoverAction?.(`Preview ${case_count} cases from database`);
            }
          }}
          onMouseLeave={() => onHoverAction?.(null)}
        >
          <i className="bi bi-database-down"></i>
        </button>
        <button 
          className="router-action-btn run" 
          onClick={onRun}
          onMouseEnter={() => {
            const toFetch = case_count - lockedCount;
            if (toFetch <= 0) {
              onHoverAction?.(`✓ Condition fulfilled (${lockedCount}/${case_count} locked) — skip to basket`);
            } else if (lockedCount > 0) {
              onHoverAction?.(`Execute: Fetch ${toFetch} new + ${lockedCount} locked = ${case_count} cases to basket`);
            } else {
              onHoverAction?.(`Execute: Fetch ${case_count} cases and add to basket`);
            }
          }}
          onMouseLeave={() => onHoverAction?.(null)}
        >
          <i className="bi bi-cart-check"></i>
        </button>
      </div>
    </div>
  );
}
