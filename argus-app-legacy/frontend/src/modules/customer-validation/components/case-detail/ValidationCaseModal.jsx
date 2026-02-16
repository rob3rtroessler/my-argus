/**
 * ValidationCaseModal - Case detail modal for Customer Validation module
 * 
 * Features:
 * - Expandable code items with Rationale, Assessment, Feedback
 * - Click-to-highlight: Click rationale to highlight span in clinical note
 * - Separate sections for Original vs Added codes
 * - Real descriptions and spans from enriched data
 * - Comments & feedback functionality with history tracking
 */
import React, { useState, useMemo, useCallback, useEffect } from 'react';
import { Modal, Button, Collapse, Spinner, OverlayTrigger, Popover } from 'react-bootstrap';

// Reuse data processor from coding-quality
import { processCaseData } from '@/modules/coding-quality/utils/dataProcessor';

// Feedback and case status hooks
import { useCodeFeedback, useSubmitFeedback, useUpdateFeedback, useDeleteFeedback, useUpdateCaseStatus } from '../../api/queries';

// Special markers for case-level feedback
const CASE_LEVEL_CODE = 'CASE';
const CASE_LEVEL_TYPE = 'CASE';

// Severity color mapping (keys match category format after stripping number prefix)
const SEVERITY_COLORS = {
  'IDEAL': { bg: '#28a74515', border: '#28a74550', text: '#1e7e34' },
  'LOW': { bg: '#17a2b815', border: '#17a2b850', text: '#117a8b' },
  'MEDIUM': { bg: '#ffc10715', border: '#ffc10750', text: '#856404' },
  'HIGH': { bg: '#fd7e1415', border: '#fd7e1450', text: '#c45d00' },
  'CRITICAL': { bg: '#dc354515', border: '#dc354550', text: '#bd2130' },
};

// --- Sub-Components ---

/**
 * ValidationCodeItem - Expandable code row with validation feedback
 */
const ValidationCodeItem = ({ codeDetail, caseId, location, onHighlightSpan, onClearHighlight }) => {
  const { code, description, category, penalty, assessment, span } = codeDetail;
  const [isExpanded, setIsExpanded] = useState(false);
  
  // Feedback state
  const [feedbackType, setFeedbackType] = useState(null); // 'agree' | 'disagree' | null
  const [comment, setComment] = useState('');
  const [showHistory, setShowHistory] = useState(false);
  
  // Fetch existing feedback for this code
  const { data: feedbackData, isLoading: feedbackLoading } = useCodeFeedback(caseId, code, location);
  
  // Mutations
  const submitFeedback = useSubmitFeedback();
  const updateFeedback = useUpdateFeedback();
  const deleteFeedback = useDeleteFeedback();
  
  // Sync local state with fetched current feedback
  useEffect(() => {
    if (feedbackData?.current) {
      setFeedbackType(feedbackData.current.feedback_type);
      setComment(feedbackData.current.comment || '');
    } else {
      setFeedbackType(null);
      setComment('');
    }
  }, [feedbackData?.current]);

  // Auto-highlight span when expanded
  const handleToggleExpand = () => {
    const newExpanded = !isExpanded;
    setIsExpanded(newExpanded);
    
    if (newExpanded && span && span.span_text && span.span_start !== null) {
      // Expanding: highlight the span
      onHighlightSpan?.(span.span_start, span.span_end, code);
    } else if (!newExpanded) {
      // Collapsing: clear highlight
      onClearHighlight?.();
    }
  };

  // Category color mapping
  const getCatColor = (cat) => {
    const c = (cat || '').toLowerCase();
    if (c.includes('ideal')) return '#28a745';
    if (c.includes('low')) return '#17a2b8'; 
    if (c.includes('medium')) return '#ffc107';
    if (c.includes('high')) return '#fd7e14';
    if (c.includes('critical')) return '#dc3545';
    return '#6c757d';
  };

  // Semantic icon mapping (Option A: Filled circles)
  const getSeverityIcon = (cat) => {
    const c = (cat || '').toLowerCase();
    if (c.includes('ideal')) return 'bi-check-circle-fill';
    if (c.includes('low')) return 'bi-info-circle-fill';
    if (c.includes('medium')) return 'bi-exclamation-circle-fill';
    if (c.includes('high')) return 'bi-exclamation-triangle-fill';
    if (c.includes('critical')) return 'bi-x-circle-fill';
    return 'bi-check-circle-fill'; // default to ideal
  };

  const formatDeduction = (score) => {
    if (score == null) return '0.00';
    const val = Number(score);
    if (val === 0) return '0.00';
    return `-${Math.abs(val).toFixed(2)}`;
  };

  const catColor = getCatColor(category);
  const severityIcon = getSeverityIcon(category);
  const severityLabel = category?.replace(/^\d_/, '') || 'IDEAL';
  
  // Use description from enriched data, fallback to placeholder
  const displayDescription = description || 'Description not available';
  
  // Use span from enriched data
  const hasSpan = span && span.span_text && span.span_start !== null;
  const rationaleText = hasSpan 
    ? `"${span.span_text}"` 
    : 'No rationale span available for this code.';

  return (
    <div className="mb-2 border rounded bg-white overflow-hidden shadow-sm">
      {/* Collapsed Header Row */}
      <div 
        className="d-flex align-items-center justify-content-between px-3 py-2"
        style={{ cursor: 'pointer', background: isExpanded ? 'rgba(151, 61, 218, 0.03)' : 'transparent' }}
        onClick={handleToggleExpand}
      >
        <div className="d-flex align-items-center gap-2 flex-grow-1">
          {/* Code Badge with Icon - Unified colored background */}
          <span 
            className="d-inline-flex align-items-center font-monospace fw-bold rounded overflow-hidden"
            style={{ 
              background: `color-mix(in srgb, ${catColor} 15%, white)`,
              border: `1px solid color-mix(in srgb, ${catColor} 40%, transparent)`,
              fontSize: '0.85rem',
              flexShrink: 0
            }}
            title={severityLabel}
          >
            {/* Icon section */}
            <span 
              className="d-flex align-items-center px-2 py-1"
              style={{ 
                borderRight: `1px solid color-mix(in srgb, ${catColor} 25%, transparent)`,
                color: catColor === '#ffc107' ? '#856404' : catColor,
              }}
            >
              <i className={`bi ${severityIcon}`} style={{ fontSize: '0.9rem' }} />
            </span>
            {/* Code section */}
            <span 
              className="px-2 py-1"
              style={{ color: catColor === '#ffc107' ? '#856404' : catColor }}
            >
              {code}
            </span>
          </span>
          
          {/* Description */}
          <span className="text-secondary text-truncate" style={{ fontSize: '0.85rem' }}>
            {displayDescription.length > 50 ? `${displayDescription.slice(0, 50)}...` : displayDescription}
          </span>
        </div>

        {/* Chevron */}
        <i 
          className={`bi bi-chevron-${isExpanded ? 'down' : 'right'} text-muted ms-2`}
          style={{ fontSize: '0.9rem', transition: 'transform 0.2s', flexShrink: 0 }}
        />
      </div>

      {/* Expanded Content */}
      <Collapse in={isExpanded}>
        <div>
          <div className="border-top" style={{ background: '#fafbfc' }}>
            <div className="p-3">
              
              {/* RATIONALE Section */}
              <div className="mb-3">
                <div 
                  className="text-uppercase fw-bold mb-2"
                  style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                >
                  Rationale
                </div>
                <div 
                  className="p-2 rounded bg-white border"
                  style={{ 
                    fontSize: '0.85rem',
                    color: hasSpan ? '#495057' : '#adb5bd',
                    lineHeight: 1.5
                  }}
                >
                  {rationaleText}
                </div>
              </div>

              {/* ASSESSMENT Section */}
              <div className="mb-3">
                <div 
                  className="text-uppercase fw-bold mb-2"
                  style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                >
                  Assessment
                </div>
                <div 
                  className="p-2 rounded bg-white border"
                  style={{ fontSize: '0.85rem', color: '#495057', lineHeight: 1.5 }}
                >
                  {assessment || 'No assessment details available.'}
                </div>
              </div>

              {/* DEDUCTION & SEVERITY Row */}
              <div className="d-flex gap-3 mb-3">
                <div>
                  <div 
                    className="text-uppercase fw-bold mb-1"
                    style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                  >
                    Deduction
                  </div>
                  <div 
                    className="px-3 py-2 rounded text-center fw-bold"
                    style={{ 
                      background: '#fff',
                      border: '1px solid #dee2e6',
                      fontSize: '1rem',
                      color: penalty > 0 ? '#dc3545' : '#28a745',
                      minWidth: '80px'
                    }}
                  >
                    {formatDeduction(penalty)}
                  </div>
                </div>
                <div>
                  <div 
                    className="text-uppercase fw-bold mb-1"
                    style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                  >
                    Severity
                  </div>
                  <div 
                    className="px-3 py-2 rounded text-center fw-bold text-white"
                    style={{ 
                      background: catColor,
                      fontSize: '0.85rem',
                      minWidth: '80px'
                    }}
                  >
                    {severityLabel}
                  </div>
                </div>
              </div>

              {/* Divider */}
              <hr className="my-4" style={{ borderColor: '#adb5bd', borderWidth: '1px' }} />

              {/* FEEDBACK Section - Form */}
              <div className="mb-3">
                <div 
                  className="text-uppercase fw-bold mb-2"
                  style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                >
                  Feedback
                  {feedbackLoading && <Spinner size="sm" className="ms-2" />}
                </div>
                
                {/* Agree / Disagree Buttons */}
                <div className="d-flex gap-2 mb-3">
                  <button
                    className={`btn btn-sm flex-grow-1 d-flex align-items-center justify-content-center gap-2 ${
                      feedbackType === 'agree' 
                        ? 'btn-success' 
                        : 'btn-outline-success'
                    }`}
                    style={{ 
                      padding: '10px 16px',
                      fontWeight: feedbackType === 'agree' ? 600 : 400,
                      transition: 'all 0.15s'
                    }}
                    onClick={(e) => {
                      e.stopPropagation();
                      setFeedbackType(feedbackType === 'agree' ? null : 'agree');
                    }}
                  >
                    <i className="bi bi-check-circle"></i>
                    Agree
                  </button>
                  <button
                    className={`btn btn-sm flex-grow-1 d-flex align-items-center justify-content-center gap-2 ${
                      feedbackType === 'disagree' 
                        ? 'btn-danger' 
                        : 'btn-outline-danger'
                    }`}
                    style={{ 
                      padding: '10px 16px',
                      fontWeight: feedbackType === 'disagree' ? 600 : 400,
                      transition: 'all 0.15s'
                    }}
                    onClick={(e) => {
                      e.stopPropagation();
                      setFeedbackType(feedbackType === 'disagree' ? null : 'disagree');
                    }}
                  >
                    <i className="bi bi-x-circle"></i>
                    Disagree
                  </button>
                </div>

                {/* Comment Textarea */}
                <div className="mb-3">
                  <div 
                    className="text-uppercase fw-bold mb-1"
                    style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                  >
                    Comment <span className="fw-normal text-muted">(optional)</span>
                  </div>
                  <textarea
                    className="form-control"
                    rows={3}
                    placeholder="Add your feedback or reasoning..."
                    value={comment}
                    onChange={(e) => setComment(e.target.value)}
                    onClick={(e) => e.stopPropagation()}
                    style={{ fontSize: '0.85rem', resize: 'none' }}
                  />
                </div>

                {/* Submit Button */}
                <div className="d-flex justify-content-end">
                  <button
                    className="btn btn-sm px-4"
                    style={{ 
                      background: '#973DDA',
                      color: '#fff',
                      fontWeight: 500,
                      opacity: feedbackType ? 1 : 0.5
                    }}
                    disabled={!feedbackType || submitFeedback.isPending}
                    onClick={(e) => {
                      e.stopPropagation();
                      submitFeedback.mutate({
                        caseId,
                        codeValue: code,
                        codeType: location,
                        feedbackType,
                        comment: comment || null,
                      });
                    }}
                  >
                    {submitFeedback.isPending ? (
                      <><Spinner size="sm" className="me-1" /> Submitting...</>
                    ) : (
                      'Submit Feedback'
                    )}
                  </button>
                </div>
              </div>
              
              {/* FEEDBACK HISTORY Section - All entries, newest first */}
              {(() => {
                // Combine current + history into one list, newest first
                const allEntries = [];
                if (feedbackData?.current) {
                  allEntries.push({ ...feedbackData.current, _isCurrent: true });
                }
                if (feedbackData?.history) {
                  allEntries.push(...feedbackData.history.map(h => ({ ...h, _isCurrent: false })));
                }
                // Sort by created_at DESC (newest first)
                allEntries.sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
                
                if (allEntries.length === 0) return null;
                
                return (
                  <div className="mt-3">
                    <div 
                      className="d-flex align-items-center gap-2 mb-2"
                      style={{ cursor: 'pointer' }}
                      onClick={(e) => {
                        e.stopPropagation();
                        setShowHistory(!showHistory);
                      }}
                    >
                      <i className={`bi bi-chevron-${showHistory ? 'down' : 'right'} text-muted`} style={{ fontSize: '0.8rem' }} />
                      <span 
                        className="text-uppercase fw-bold"
                        style={{ fontSize: '0.65rem', letterSpacing: '0.5px', color: '#6c757d' }}
                      >
                        Feedback History ({allEntries.length})
                      </span>
                    </div>
                    
                    <Collapse in={showHistory}>
                      <div>
                        <div className="d-flex flex-column gap-2">
                          {allEntries.map((entry, idx) => (
                            <div 
                              key={entry.feedback_id} 
                              className={`p-2 rounded border ${entry._isCurrent ? 'bg-white border-primary' : 'bg-light'}`}
                              style={{ 
                                fontSize: '0.8rem',
                                borderWidth: entry._isCurrent ? '2px' : '1px',
                              }}
                            >
                              <div className="d-flex justify-content-between align-items-start mb-1">
                                <div className="d-flex align-items-center gap-2">
                                  <span 
                                    className={`badge ${entry.feedback_type === 'agree' ? 'bg-success' : 'bg-danger'}`} 
                                    style={{ fontSize: '0.65rem' }}
                                  >
                                    {entry.feedback_type === 'agree' ? '✓ Agree' : '✗ Disagree'}
                                  </span>
                                  <span className="fw-medium">{entry.user_email?.split('@')[0]}</span>
                                  {entry._isCurrent && (
                                    <span className="badge bg-primary" style={{ fontSize: '0.6rem' }}>Current</span>
                                  )}
                                </div>
                                <span className="text-muted" style={{ fontSize: '0.7rem' }}>
                                  {new Date(entry.created_at).toLocaleString()}
                                </span>
                              </div>
                              {entry.comment && (
                                <div className="text-secondary mt-1 ps-2" style={{ fontSize: '0.8rem', borderLeft: '2px solid #dee2e6' }}>
                                  {entry.comment}
                                </div>
                              )}
                            </div>
                          ))}
                        </div>
                      </div>
                    </Collapse>
                  </div>
                );
              })()}

            </div>
          </div>
        </div>
      </Collapse>
    </div>
  );
};

/**
 * TabbedCodeSection - Reusable tabbed code section with All, Original, Final, Difference, Raw views
 * Used for CPT, ICD, and Modifier sections
 */
const TabbedCodeSection = ({ title, icon, codes, rawData, caseId, location, onHighlightSpan, onClearHighlight }) => {
  const [isOpen, setIsOpen] = useState(true);
  const [activeTab, setActiveTab] = useState('all'); // 'all' | 'original' | 'final' | 'difference' | 'raw'
  
  // Derive code sets
  const originalCodes = useMemo(() => codes.filter(c => c.isOriginal), [codes]);
  const addedCodes = useMemo(() => codes.filter(c => !c.isOriginal), [codes]);
  
  // Final = added codes + original codes that are IDEAL
  const finalCodes = useMemo(() => {
    return codes.filter(c => !c.isOriginal || (c.assessment || '').toUpperCase() === 'IDEAL');
  }, [codes]);

  const tabs = [
    { key: 'all', label: 'All', count: codes.length },
    { key: 'original', label: 'Original', count: originalCodes.length },
    { key: 'final', label: 'Final', count: finalCodes.length },
    { key: 'difference', label: 'Difference', count: null },
    { key: 'raw', label: 'Raw', count: null },
  ];

  const emptyMessage = `No ${title.toLowerCase()}`;

  return (
    <div className="card mb-3 shadow-sm border-0">
      {/* Card Header */}
      <div 
        className="card-header bg-white py-2 px-3 d-flex justify-content-between align-items-center"
        onClick={() => setIsOpen(!isOpen)}
        style={{ cursor: 'pointer' }}
      >
        <h6 className="mb-0 small text-uppercase text-muted fw-bold">
          <i className={`bi ${icon} me-2`}></i> {title} ({codes.length})
        </h6>
        <i className={`bi bi-chevron-${isOpen ? 'down' : 'right'} text-muted`}></i>
      </div>

      {/* Card Body */}
      <Collapse in={isOpen}>
        <div>
          <div className="card-body p-0">
            {/* Tabs */}
            <div 
              className="d-flex border-bottom px-3 pt-2"
              style={{ background: '#fafbfc' }}
            >
              {tabs.map(tab => (
                <button
                  key={tab.key}
                  className={`btn btn-sm me-1 ${activeTab === tab.key ? 'btn-light border-bottom-0' : 'btn-link text-muted'}`}
                  onClick={(e) => { e.stopPropagation(); setActiveTab(tab.key); }}
                  style={{ 
                    borderRadius: '4px 4px 0 0',
                    fontSize: '0.75rem',
                    fontWeight: activeTab === tab.key ? 600 : 400,
                    background: activeTab === tab.key ? 'white' : 'transparent',
                    border: activeTab === tab.key ? '1px solid #dee2e6' : 'none',
                    borderBottom: activeTab === tab.key ? '1px solid white' : 'none',
                    marginBottom: '-1px',
                    textDecoration: 'none'
                  }}
                >
                  {tab.label}
                  {tab.count !== null && (
                    <span className="ms-1 text-muted" style={{ fontSize: '0.65rem' }}>({tab.count})</span>
                  )}
                </button>
              ))}
            </div>
            
            {/* Tab Content */}
            <div className="p-3" style={{ background: '#fafbfc' }}>
              {/* ALL Tab */}
              {activeTab === 'all' && (
                <div>
                  {codes.length === 0 ? (
                    <div className="text-muted text-center py-3" style={{ fontSize: '0.85rem' }}>{emptyMessage}</div>
                  ) : (
                    codes.map((item, idx) => (
                      <ValidationCodeItem 
                        key={`all-${idx}`} 
                        codeDetail={item} 
                        caseId={caseId} 
                        location={location}
                        onHighlightSpan={onHighlightSpan}
                        onClearHighlight={onClearHighlight}
                      />
                    ))
                  )}
                </div>
              )}
              
              {/* ORIGINAL Tab */}
              {activeTab === 'original' && (
                <div>
                  {originalCodes.length === 0 ? (
                    <div className="text-muted text-center py-3" style={{ fontSize: '0.85rem' }}>No original {title.toLowerCase()}</div>
                  ) : (
                    originalCodes.map((item, idx) => (
                      <ValidationCodeItem 
                        key={`orig-${idx}`} 
                        codeDetail={item} 
                        caseId={caseId} 
                        location={location}
                        onHighlightSpan={onHighlightSpan}
                        onClearHighlight={onClearHighlight}
                      />
                    ))
                  )}
                </div>
              )}
              
              {/* FINAL Tab */}
              {activeTab === 'final' && (
                <div>
                  {finalCodes.length === 0 ? (
                    <div className="text-muted text-center py-3" style={{ fontSize: '0.85rem' }}>No final {title.toLowerCase()}</div>
                  ) : (
                    finalCodes.map((item, idx) => (
                      <ValidationCodeItem 
                        key={`final-${idx}`} 
                        codeDetail={{ ...item, showAddedBadge: !item.isOriginal }} 
                        caseId={caseId} 
                        location={location}
                        onHighlightSpan={onHighlightSpan}
                        onClearHighlight={onClearHighlight}
                      />
                    ))
                  )}
                </div>
              )}
              
              {/* DIFFERENCE Tab - GitHub-style side by side diff */}
              {activeTab === 'difference' && (
                <div 
                  className="d-flex rounded overflow-hidden"
                  style={{ 
                    border: '1px solid #e9ecef',
                    background: '#fafbfc',
                    minHeight: '120px'
                  }}
                >
                  {/* Left: Original */}
                  <div 
                    style={{ 
                      width: '50%',
                      borderRight: '1px solid #e9ecef',
                      maxHeight: '350px',
                      overflowY: 'auto'
                    }}
                  >
                    <div 
                      className="px-3 py-2 d-flex align-items-center justify-content-between"
                      style={{ 
                        background: '#f1f3f5', 
                        borderBottom: '1px solid #e9ecef',
                        position: 'sticky',
                        top: 0,
                        zIndex: 1
                      }}
                    >
                      <span className="text-uppercase fw-bold" style={{ fontSize: '0.65rem', color: '#6c757d' }}>
                        Original
                      </span>
                      <span className="badge bg-secondary-subtle text-secondary" style={{ fontSize: '0.6rem' }}>
                        {originalCodes.length}
                      </span>
                    </div>
                    {originalCodes.length === 0 ? (
                      <div className="text-muted text-center py-4" style={{ fontSize: '0.8rem' }}>No codes</div>
                    ) : (
                      <div>
                        {originalCodes.map((item, idx) => {
                          const isRemoved = (item.assessment || '').toUpperCase() !== 'IDEAL';
                          // item.penalty is the deduction amount (e.g., 0.25 means -0.25 points)
                          const penaltyDisplay = item.penalty != null && item.penalty > 0.001 ? `−${item.penalty.toFixed(2)}` : null;
                          // item.category contains the severity (e.g., "1_LOW", "2_MEDIUM", "3_HIGH")
                          const severityCategory = item.category || '0_IDEAL';
                          const severityLabel = severityCategory.replace(/^\d_/, ''); // "LOW", "MEDIUM", etc.
                          const severityColors = SEVERITY_COLORS[severityLabel] || SEVERITY_COLORS['CRITICAL'];
                          
                          const popoverContent = (
                            <Popover id={`popover-orig-${idx}`} style={{ maxWidth: '350px' }}>
                              <Popover.Body className="p-2">
                                <div className="fw-medium mb-1" style={{ fontSize: '0.8rem', color: '#495057' }}>
                                  {item.code}
                                </div>
                                {item.description && (
                                  <div 
                                    className="text-muted mb-2" 
                                    style={{ fontSize: '0.75rem', lineHeight: 1.4 }}
                                  >
                                    {item.description}
                                  </div>
                                )}
                                <div 
                                  className="pt-2 d-flex flex-column gap-1" 
                                  style={{ 
                                    borderTop: '1px solid #e9ecef',
                                    fontSize: '0.7rem' 
                                  }}
                                >
                                  <div className="d-flex justify-content-between">
                                    <span className="text-muted">Assessment</span>
                                    <span className="fw-medium" style={{ color: '#495057' }}>
                                      {item.assessment || 'IDEAL'}
                                    </span>
                                  </div>
                                  {penaltyDisplay && (
                                    <div className="d-flex justify-content-between">
                                      <span className="text-muted">Penalty</span>
                                      <span className="fw-medium" style={{ color: severityColors.text }}>
                                        {penaltyDisplay}
                                      </span>
                                    </div>
                                  )}
                                  <div className="d-flex justify-content-between">
                                    <span className="text-muted">Severity</span>
                                    <span 
                                      className="badge fw-medium"
                                      style={{ 
                                        background: severityColors.bg,
                                        border: `1px solid ${severityColors.border}`,
                                        color: severityColors.text,
                                        fontSize: '0.65rem'
                                      }}
                                    >
                                      {severityLabel}
                                    </span>
                                  </div>
                                </div>
                                {/* Justification/Span */}
                                {item.span?.span_text && (
                                  <div 
                                    className="mt-2 pt-2" 
                                    style={{ borderTop: '1px solid #e9ecef' }}
                                  >
                                    <div 
                                      className="text-uppercase fw-bold mb-1"
                                      style={{ fontSize: '0.6rem', color: '#6c757d', letterSpacing: '0.5px' }}
                                    >
                                      Justification
                                    </div>
                                    <div 
                                      style={{ 
                                        fontSize: '0.7rem', 
                                        color: '#495057',
                                        background: 'rgba(151, 61, 218, 0.08)',
                                        border: '1px solid rgba(151, 61, 218, 0.2)',
                                        borderRadius: '4px',
                                        padding: '6px 8px',
                                        lineHeight: 1.4,
                                        maxHeight: '100px',
                                        overflow: 'auto'
                                      }}
                                    >
                                      {item.span.span_text}
                                    </div>
                                  </div>
                                )}
                              </Popover.Body>
                            </Popover>
                          );
                          
                          return (
                            <OverlayTrigger
                              key={`diff-orig-${idx}`}
                              trigger={['hover', 'focus']}
                              placement="right"
                              delay={{ show: 150, hide: 0 }}
                              overlay={popoverContent}
                            >
                              <div 
                                className="d-flex align-items-center px-3 py-1"
                                style={{ 
                                  cursor: item.span?.span_start != null ? 'pointer' : 'default',
                                  background: isRemoved ? 'rgba(220, 53, 69, 0.06)' : 'transparent',
                                  borderBottom: '1px solid #f0f0f0',
                                  transition: 'background 0.15s ease'
                                }}
                                onClick={() => item.span?.span_start != null && onHighlightSpan(item.span.span_start, item.span.span_end, item.code)}
                                onMouseEnter={(e) => e.currentTarget.style.background = isRemoved ? 'rgba(220, 53, 69, 0.12)' : '#f8f9fa'}
                                onMouseLeave={(e) => e.currentTarget.style.background = isRemoved ? 'rgba(220, 53, 69, 0.06)' : 'transparent'}
                              >
                                <span 
                                  style={{ 
                                    width: '16px',
                                    color: isRemoved ? '#dc3545' : 'transparent',
                                    fontWeight: 600,
                                    fontSize: '0.85rem'
                                  }}
                                >
                                  −
                                </span>
                                <code 
                                  style={{ 
                                    fontSize: '0.8rem',
                                    color: isRemoved ? '#dc3545' : '#495057',
                                    textDecoration: isRemoved ? 'line-through' : 'none',
                                    background: 'transparent'
                                  }}
                                >
                                  {item.code}
                                </code>
                                {isRemoved && (
                                  <span 
                                    className="ms-2 badge"
                                    style={{ 
                                      fontSize: '0.6rem',
                                      fontWeight: 500,
                                      background: severityColors.bg,
                                      color: severityColors.text,
                                      border: `1px solid ${severityColors.border}`,
                                      padding: '2px 6px'
                                    }}
                                  >
                                    {penaltyDisplay || '0'} | {severityLabel}
                                  </span>
                                )}
                              </div>
                            </OverlayTrigger>
                          );
                        })}
                      </div>
                    )}
                  </div>
                  
                  {/* Right: Final */}
                  <div 
                    style={{ 
                      width: '50%',
                      maxHeight: '350px',
                      overflowY: 'auto'
                    }}
                  >
                    <div 
                      className="px-3 py-2 d-flex align-items-center justify-content-between"
                      style={{ 
                        background: '#f1f3f5', 
                        borderBottom: '1px solid #e9ecef',
                        position: 'sticky',
                        top: 0,
                        zIndex: 1
                      }}
                    >
                      <span className="text-uppercase fw-bold" style={{ fontSize: '0.65rem', color: '#6c757d' }}>
                        Final
                      </span>
                      <span className="badge bg-secondary-subtle text-secondary" style={{ fontSize: '0.6rem' }}>
                        {finalCodes.length}
                      </span>
                    </div>
                    {finalCodes.length === 0 ? (
                      <div className="text-muted text-center py-4" style={{ fontSize: '0.8rem' }}>No codes</div>
                    ) : (
                      <div>
                        {finalCodes.map((item, idx) => {
                          const isAdded = !item.isOriginal;
                          // item.penalty is the deduction amount (e.g., 0.25 means -0.25 points)
                          const penaltyDisplay = item.penalty != null && item.penalty > 0.001 ? `−${item.penalty.toFixed(2)}` : null;
                          // item.category contains the severity (e.g., "1_LOW", "2_MEDIUM", "3_HIGH")
                          const severityCategory = item.category || '0_IDEAL';
                          const severityLabel = severityCategory.replace(/^\d_/, ''); // "LOW", "MEDIUM", etc.
                          const severityColors = SEVERITY_COLORS[severityLabel] || SEVERITY_COLORS['IDEAL'];
                          
                          // Show penalty/severity if penalty > 0 OR if severity is not IDEAL (e.g., code was penalized on original side, penalty=0 here)
                          const showPenaltyInfo = penaltyDisplay || severityLabel !== 'IDEAL';
                          
                          const popoverContent = (
                            <Popover id={`popover-final-${idx}`} style={{ maxWidth: '350px' }}>
                              <Popover.Body className="p-2">
                                <div className="fw-medium mb-1" style={{ fontSize: '0.8rem', color: '#495057' }}>
                                  {item.code}
                                </div>
                                {item.description && (
                                  <div 
                                    className="text-muted mb-2" 
                                    style={{ fontSize: '0.75rem', lineHeight: 1.4 }}
                                  >
                                    {item.description}
                                  </div>
                                )}
                                <div 
                                  className="pt-2 d-flex flex-column gap-1" 
                                  style={{ 
                                    borderTop: '1px solid #e9ecef',
                                    fontSize: '0.7rem' 
                                  }}
                                >
                                  <div className="d-flex justify-content-between">
                                    <span className="text-muted">Assessment</span>
                                    <span className="fw-medium" style={{ color: '#495057' }}>
                                      {item.assessment || 'IDEAL'}
                                    </span>
                                  </div>
                                  {/* Show penalty if > 0 OR if severity is not IDEAL (to show 0 penalty for already-penalized codes) */}
                                  {showPenaltyInfo && (
                                    <div className="d-flex justify-content-between">
                                      <span className="text-muted">Penalty</span>
                                      <span className="fw-medium" style={{ color: severityColors.text }}>
                                        {penaltyDisplay || '0'}
                                      </span>
                                    </div>
                                  )}
                                  {/* Only show severity if not IDEAL */}
                                  {severityLabel !== 'IDEAL' && (
                                    <div className="d-flex justify-content-between">
                                      <span className="text-muted">Severity</span>
                                      <span 
                                        className="badge fw-medium"
                                        style={{ 
                                          background: severityColors.bg,
                                          border: `1px solid ${severityColors.border}`,
                                          color: severityColors.text,
                                          fontSize: '0.65rem'
                                        }}
                                      >
                                        {severityLabel}
                                      </span>
                                    </div>
                                  )}
                                </div>
                                {/* Justification/Span */}
                                {item.span?.span_text && (
                                  <div 
                                    className="mt-2 pt-2" 
                                    style={{ borderTop: '1px solid #e9ecef' }}
                                  >
                                    <div 
                                      className="text-uppercase fw-bold mb-1"
                                      style={{ fontSize: '0.6rem', color: '#6c757d', letterSpacing: '0.5px' }}
                                    >
                                      Justification
                                    </div>
                                    <div 
                                      style={{ 
                                        fontSize: '0.7rem', 
                                        color: '#495057',
                                        background: 'rgba(151, 61, 218, 0.08)',
                                        border: '1px solid rgba(151, 61, 218, 0.2)',
                                        borderRadius: '4px',
                                        padding: '6px 8px',
                                        lineHeight: 1.4,
                                        maxHeight: '100px',
                                        overflow: 'auto'
                                      }}
                                    >
                                      {item.span.span_text}
                                    </div>
                                  </div>
                                )}
                              </Popover.Body>
                            </Popover>
                          );
                          
                          return (
                            <OverlayTrigger
                              key={`diff-final-${idx}`}
                              trigger={['hover', 'focus']}
                              placement="left"
                              delay={{ show: 150, hide: 0 }}
                              overlay={popoverContent}
                            >
                              <div 
                                className="d-flex align-items-center px-3 py-1"
                                style={{ 
                                  cursor: item.span?.span_start != null ? 'pointer' : 'default',
                                  background: isAdded ? 'rgba(25, 135, 84, 0.06)' : 'transparent',
                                  borderBottom: '1px solid #f0f0f0',
                                  transition: 'background 0.15s ease'
                                }}
                                onClick={() => item.span?.span_start != null && onHighlightSpan(item.span.span_start, item.span.span_end, item.code)}
                                onMouseEnter={(e) => e.currentTarget.style.background = isAdded ? 'rgba(25, 135, 84, 0.12)' : '#f8f9fa'}
                                onMouseLeave={(e) => e.currentTarget.style.background = isAdded ? 'rgba(25, 135, 84, 0.06)' : 'transparent'}
                              >
                                <span 
                                  style={{ 
                                    width: '16px',
                                    color: isAdded ? '#198754' : 'transparent',
                                    fontWeight: 600,
                                    fontSize: '0.85rem'
                                  }}
                                >
                                  +
                                </span>
                                <code 
                                  style={{ 
                                    fontSize: '0.8rem',
                                    color: isAdded ? '#198754' : '#495057',
                                    background: 'transparent'
                                  }}
                                >
                                  {item.code}
                                </code>
                                {/* Show badge for: added codes, or non-added codes with non-IDEAL severity (penalty=0, already applied) */}
                                {(isAdded || showPenaltyInfo) && (
                                  <span 
                                    className="ms-2 badge"
                                    style={{ 
                                      fontSize: '0.6rem',
                                      fontWeight: 500,
                                      background: showPenaltyInfo ? severityColors.bg : 'rgba(25, 135, 84, 0.1)',
                                      color: showPenaltyInfo ? severityColors.text : '#198754',
                                      border: `1px solid ${showPenaltyInfo ? severityColors.border : 'rgba(25, 135, 84, 0.2)'}`,
                                      padding: '2px 6px'
                                    }}
                                  >
                                    {showPenaltyInfo ? `${penaltyDisplay || '0'} | ${severityLabel}` : 'ADDED'}
                                  </span>
                                )}
                              </div>
                            </OverlayTrigger>
                          );
                        })}
                      </div>
                    )}
                  </div>
                </div>
              )}
              
              {/* RAW Tab - Show raw JSON */}
              {activeTab === 'raw' && (
                <div 
                  style={{ 
                    maxHeight: '400px', 
                    overflowY: 'auto',
                    background: 'white',
                    border: '1px solid #e9ecef',
                    borderRadius: '6px',
                    padding: '12px'
                  }}
                >
                  <pre 
                    style={{ 
                      margin: 0,
                      fontSize: '0.7rem',
                      color: '#495057',
                      fontFamily: 'Monaco, Consolas, "Courier New", monospace',
                      whiteSpace: 'pre-wrap',
                      wordBreak: 'break-all',
                      lineHeight: 1.5
                    }}
                  >
                    {JSON.stringify(rawData, null, 2)}
                  </pre>
                </div>
              )}
            </div>
          </div>
        </div>
      </Collapse>
    </div>
  );
};


/**
 * CollapsibleCard - Generic collapsible card wrapper
 */
const CollapsibleCard = ({ title, icon, children, defaultOpen = true }) => {
  const [open, setOpen] = useState(defaultOpen);

  return (
    <div className="card mb-3 shadow-sm border-0">
      <div 
        className="card-header bg-white py-2 px-3 d-flex justify-content-between align-items-center"
        onClick={() => setOpen(!open)}
        style={{ cursor: 'pointer' }}
      >
        <h6 className="mb-0 small text-uppercase text-muted fw-bold">
          <i className={`bi ${icon} me-2`}></i> {title}
        </h6>
        <i className={`bi bi-chevron-${open ? 'down' : 'right'} text-muted`}></i>
      </div>
      <Collapse in={open}>
        <div>
          <div className="card-body p-3" style={{ background: '#fafbfc' }}>
            {children}
          </div>
        </div>
      </Collapse>
    </div>
  );
};

/**
 * ClinicalNote - Clinical note display with highlight support
 */
const ClinicalNote = ({ note, highlightStart, highlightEnd, highlightCode }) => {
  const highlightRef = React.useRef(null);

  // Scroll to highlight when it changes
  React.useEffect(() => {
    if (highlightRef.current && highlightStart !== null) {
      highlightRef.current.scrollIntoView({ 
        behavior: 'smooth', 
        block: 'center' 
      });
    }
  }, [highlightStart, highlightEnd]);

  if (!note) {
    return (
      <pre className="p-3 bg-light rounded border" style={{ whiteSpace: 'pre-wrap', fontFamily: 'Inter, sans-serif', fontSize: '0.9rem', lineHeight: 1.6, color: '#adb5bd' }}>
        No clinical note available.
      </pre>
    );
  }

  // If no highlight, render plain note
  if (highlightStart === null || highlightEnd === null) {
    return (
      <pre className="p-3 bg-light rounded border" style={{ whiteSpace: 'pre-wrap', fontFamily: 'Inter, sans-serif', fontSize: '0.9rem', lineHeight: 1.6, color: '#2c3e50' }}>
        {note}
      </pre>
    );
  }

  // Split note into before, highlight, after
  const before = note.slice(0, highlightStart);
  const highlighted = note.slice(highlightStart, highlightEnd);
  const after = note.slice(highlightEnd);

  return (
    <pre className="p-3 bg-light rounded border" style={{ whiteSpace: 'pre-wrap', fontFamily: 'Inter, sans-serif', fontSize: '0.9rem', lineHeight: 1.6, color: '#2c3e50' }}>
      {before}
      <mark 
        ref={highlightRef}
        style={{ 
          background: 'rgba(151, 61, 218, 0.25)', 
          padding: '2px 0',
          borderRadius: '2px',
          boxShadow: '0 0 0 2px rgba(151, 61, 218, 0.25)'
        }}
        title={`Supporting text for code: ${highlightCode}`}
      >
        {highlighted}
      </mark>
      {after}
    </pre>
  );
};

// --- Main Modal Component ---

const ValidationCaseModal = ({ show, onHide, caseData }) => {
  // Process data to get enriched structure (original/ideal codes)
  const processedCase = useMemo(() => processCaseData(caseData), [caseData]);
  
  // Highlight state for clinical note
  const [highlight, setHighlight] = useState({ start: null, end: null, code: null });
  
  // Constitutional case state
  const [isConstitutional, setIsConstitutional] = useState(caseData?.is_constitutional_case || false);
  
  // Case note state (stored in feedback table with code_value='CASE')
  const [caseNote, setCaseNote] = useState('');
  const [noteSaveStatus, setNoteSaveStatus] = useState(null); // 'saving' | 'saved' | null
  
  // Case status mutation
  const updateCaseStatus = useUpdateCaseStatus();
  
  // Fetch case-level feedback (for case note)
  const { data: caseNoteFeedback } = useCodeFeedback(
    caseData?.case_id, 
    CASE_LEVEL_CODE, 
    CASE_LEVEL_TYPE
  );
  
  // Submit case note mutation
  const submitCaseNote = useSubmitFeedback();
  
  // Delete case note mutation
  const deleteCaseNote = useDeleteFeedback();
  
  // Sync constitutional state when caseData changes
  useEffect(() => {
    setIsConstitutional(caseData?.is_constitutional_case || false);
  }, [caseData?.case_id, caseData?.is_constitutional_case]);
  
  // Sync case note from feedback when it loads
  useEffect(() => {
    if (caseNoteFeedback?.current?.comment) {
      setCaseNote(caseNoteFeedback.current.comment);
    } else {
      setCaseNote('');
    }
    setNoteSaveStatus(null);
  }, [caseNoteFeedback?.current?.comment, caseData?.case_id]);

  // Handler to highlight span in clinical note (scrolling handled by ClinicalNote component)
  const handleHighlightSpan = useCallback((start, end, code) => {
    setHighlight({ start, end, code });
  }, []);

  // Clear highlight
  const clearHighlight = useCallback(() => {
    setHighlight({ start: null, end: null, code: null });
  }, []);

  // Extract code lists with enriched data (descriptions, spans)
  const cptList = useMemo(() => {
    if (!processedCase?.mapped_cpt_v1?.codes) return [];
    const mapped = processedCase.mapped_cpt_v1;
    return mapped.codes.map((code, i) => ({
      code,
      description: mapped.descriptions?.[i] || null,
      isOriginal: mapped.original?.[i],
      assessment: mapped.assessments?.[i],
      category: mapped.new_category?.[i],
      // penalty is the deduction amount (e.g., 0.2 means -0.2 points off)
      penalty: mapped.rubric_points?.[i] ?? mapped.new_error_score?.[i],
      span: mapped.spans?.[i] || null
    }));
  }, [processedCase?.mapped_cpt_v1]);

  const icdList = useMemo(() => {
    if (!processedCase?.mapped_icd_v1?.codes) return [];
    const mapped = processedCase.mapped_icd_v1;
    return mapped.codes.map((code, i) => ({
      code,
      description: mapped.descriptions?.[i] || null,
      isOriginal: mapped.original?.[i],
      assessment: mapped.assessments?.[i],
      category: mapped.new_category?.[i],
      // penalty is the deduction amount (e.g., 0.2 means -0.2 points off)
      penalty: mapped.rubric_points?.[i] ?? mapped.new_error_score?.[i],
      span: mapped.spans?.[i] || null
    }));
  }, [processedCase?.mapped_icd_v1]);

  const modList = useMemo(() => {
    if (!processedCase?.mapped_modifier_v1?.codes) return [];
    const mapped = processedCase.mapped_modifier_v1;
    return mapped.codes.map((code, i) => ({
      code,
      description: mapped.descriptions?.[i] || null,
      isOriginal: mapped.original?.[i],
      assessment: mapped.assessments?.[i],
      category: mapped.new_category?.[i],
      // penalty is the deduction amount (e.g., 0.2 means -0.2 points off)
      penalty: mapped.rubric_points?.[i] ?? mapped.new_error_score?.[i],
      span: mapped.spans?.[i] || null
    }));
  }, [processedCase?.mapped_modifier_v1]);

  // Early return after all hooks
  if (!processedCase) return null;

  const { 
    case_id, note, 
    total_new_score, overall_final_category,
    cpt_new_score, icd_new_score, modifier_new_score,
    cpt_final_category, icd_final_category, modifier_final_category, 
    metrics 
  } = processedCase;

  // Safe Score Access
  const safeScore = (score) => score ?? 10;
  const cptS = safeScore(cpt_new_score);
  const icdS = safeScore(icd_new_score);
  const modS = safeScore(modifier_new_score);
  const totalS = safeScore(total_new_score);

  // Calculate Penalties
  const cptPenalty = 10 - cptS;
  const icdPenalty = 10 - icdS;
  const modPenalty = 10 - modS;
  const totalPenalty = 10 - totalS;

  const getCategoryBadge = (cat) => {
    if (!cat) return <span className="text-muted">-</span>;
    const map = {
      '0_IDEAL': '#28a745',
      '1_LOW': '#17a2b8',
      '2_MEDIUM': '#ffc107',
      '3_HIGH': '#fd7e14',
      '5_CRITICAL': '#dc3545'
    };
    const bg = map[cat] || '#6c757d';
    const label = cat.replace(/^\d_/, '');
    return <span className="badge fw-normal" style={{ backgroundColor: bg, color: cat === '2_MEDIUM' ? '#212529' : '#fff' }}>{label}</span>;
  };

  const getTotalColor = (cat) => {
    const map = {
      '0_IDEAL': '#28a745',
      '1_LOW': '#17a2b8',
      '2_MEDIUM': '#ffc107',
      '3_HIGH': '#fd7e14',
      '5_CRITICAL': '#dc3545'
    };
    return map[cat] || '#212529';
  };

  const formatPenalty = (val) => {
    if (Math.abs(val) < 0.001) return '0';
    return `−${Math.abs(val).toFixed(2)}`;
  };
  
  // Handler for constitutional toggle
  const handleConstitutionalToggle = async () => {
    const newValue = !isConstitutional;
    setIsConstitutional(newValue);
    
    try {
      await updateCaseStatus.mutateAsync({
        caseId: case_id,
        isConstitutionalCase: newValue,
      });
    } catch (error) {
      // Revert on error
      setIsConstitutional(!newValue);
      console.error('Failed to update constitutional status:', error);
    }
  };
  
  // Handler for saving case note (uses feedback table with CASE marker)
  const handleSaveCaseNote = async () => {
    if (!caseNote.trim()) return;
    
    setNoteSaveStatus('saving');
    
    try {
      await submitCaseNote.mutateAsync({
        caseId: case_id,
        codeValue: CASE_LEVEL_CODE,
        codeType: CASE_LEVEL_TYPE,
        feedbackType: 'note',
        comment: caseNote.trim(),
      });
      setNoteSaveStatus('saved');
      // Clear "saved" status after 2 seconds
      setTimeout(() => setNoteSaveStatus(null), 2000);
    } catch (error) {
      setNoteSaveStatus(null);
      console.error('Failed to save case note:', error);
    }
  };
  
  // Handler for deleting case note (accepts feedbackId to delete any note)
  const [deletingNoteId, setDeletingNoteId] = useState(null);
  
  const handleDeleteCaseNote = async (feedbackId) => {
    if (!feedbackId) return;
    
    setDeletingNoteId(feedbackId);
    
    try {
      await deleteCaseNote.mutateAsync({ feedbackId });
      // Clear input if we deleted the current note
      if (feedbackId === caseNoteFeedback?.current?.feedback_id) {
        setCaseNote('');
      }
      setNoteSaveStatus('deleted');
      setTimeout(() => setNoteSaveStatus(null), 2000);
    } catch (error) {
      console.error('Failed to delete case note:', error);
    } finally {
      setDeletingNoteId(null);
    }
  };

  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      size="xl" 
      scrollable 
      dialogClassName="modal-66w" 
      contentClassName="h-100"
      style={{ '--bs-modal-border-radius': '8px' }}
    >
      <Modal.Header 
        closeButton 
        style={{ 
          background: 'color-mix(in srgb, #973DDA 6%, white)',
          borderBottom: '1px solid color-mix(in srgb, #973DDA 15%, #e9ecef)',
          height: '42px',
          minHeight: '42px',
          padding: '0 12px'
        }}
      >
        <Modal.Title 
          style={{ fontWeight: 600, fontSize: '0.9rem', color: '#6c757d', fontFamily: 'monospace' }}
        >
          {case_id}
        </Modal.Title>
      </Modal.Header>
      <Modal.Body className="p-0" style={{ backgroundColor: '#f8f9fa' }}>
        <div className="d-flex h-100">
          {/* LEFT: Clinical Note (60%) */}
          <div id="clinical-note-section" className="flex-grow-1 p-3 overflow-auto bg-white border-end" style={{ flexBasis: '60%' }}>
            <div className="mb-3">
              <h6 className="text-uppercase text-muted small fw-bold mb-0">
                <i className="bi bi-file-text me-2"></i>Clinical Documentation
              </h6>
            </div>
            <ClinicalNote 
              note={note}
              highlightStart={highlight.start}
              highlightEnd={highlight.end}
              highlightCode={highlight.code}
            />
          </div>

          {/* RIGHT: Assessment Panel (40%) */}
          <div className="p-3 overflow-auto" style={{ flexBasis: '40%', minWidth: '420px' }}>
            
            {/* 1. Quality Card */}
            <CollapsibleCard title="Quality" icon="bi-clipboard-check">
              {/* Shared card style for all three sections */}
              {(() => {
                const cardStyle = {
                  background: '#fafbfc',
                  border: '1px solid #e9ecef',
                  borderRadius: '8px',
                };
                const cardHeaderStyle = {
                  fontSize: '0.7rem',
                  fontWeight: 600,
                  color: '#6c757d',
                  textTransform: 'uppercase',
                  letterSpacing: '0.5px',
                  marginBottom: '8px',
                };
                return (
                  <div className="d-flex flex-column gap-2">
                    {/* 1. Score Table */}
                    <div style={cardStyle} className="px-3 py-2">
                      <table className="w-100 mb-0" style={{ fontSize: '0.8rem' }}>
                        <thead>
                          <tr>
                            <th className="text-center text-muted fw-normal pb-1" style={{ width: '25%' }}>CPT Penalty</th>
                            <th className="text-center text-muted fw-normal pb-1" style={{ width: '25%' }}>ICD Penalty</th>
                            <th className="text-center text-muted fw-normal pb-1" style={{ width: '25%' }}>MOD Penalty</th>
                            <th className="text-center fw-medium pb-1" style={{ width: '25%', color: '#495057' }}>Total Score</th>
                          </tr>
                        </thead>
                        <tbody>
                          <tr>
                            <td className="text-center pt-1">
                              <span className="font-monospace fw-bold" style={{ color: cptPenalty > 0 ? '#dc3545' : '#adb5bd' }}>
                                {formatPenalty(cptPenalty)}
                              </span>
                            </td>
                            <td className="text-center pt-1">
                              <span className="font-monospace fw-bold" style={{ color: icdPenalty > 0 ? '#dc3545' : '#adb5bd' }}>
                                {formatPenalty(icdPenalty)}
                              </span>
                            </td>
                            <td className="text-center pt-1">
                              <span className="font-monospace fw-bold" style={{ color: modPenalty > 0 ? '#dc3545' : '#adb5bd' }}>
                                {formatPenalty(modPenalty)}
                              </span>
                            </td>
                            <td className="text-center pt-1">
                              <span className="font-monospace fw-bold" style={{ color: getTotalColor(overall_final_category) }}>
                                {totalS.toFixed(2)}/10
                              </span>
                            </td>
                          </tr>
                        </tbody>
                      </table>
                    </div>

                    {/* 2. Constitutional Case - Compact */}
                    <div 
                      style={{
                        ...cardStyle,
                        background: isConstitutional ? 'rgba(151, 61, 218, 0.04)' : '#fafbfc',
                        borderColor: isConstitutional ? 'rgba(151, 61, 218, 0.2)' : '#e9ecef',
                        transition: 'all 0.2s ease',
                        padding: '8px 12px'
                      }} 
                    >
                      <div className="d-flex align-items-center justify-content-between" style={{ lineHeight: 1 }}>
                        <span style={{ fontSize: '0.8rem', color: isConstitutional ? '#973DDA' : '#6c757d' }}>
                          Constitutional Case
                        </span>
                        <div className="d-flex align-items-center gap-2">
                          {updateCaseStatus.isPending && (
                            <Spinner 
                              size="sm" 
                              animation="border" 
                              style={{ width: '0.75rem', height: '0.75rem', color: '#973DDA' }} 
                            />
                          )}
                          <div className="form-check form-switch" style={{ margin: 0, padding: 0, minHeight: 'auto' }}>
                            <input 
                              type="checkbox" 
                              role="switch"
                              id="constitutionalSwitch"
                              checked={isConstitutional}
                              onChange={handleConstitutionalToggle}
                              disabled={updateCaseStatus.isPending}
                              className="form-check-input"
                              style={{ 
                                cursor: updateCaseStatus.isPending ? 'wait' : 'pointer', 
                                width: '2em', 
                                height: '1em',
                                margin: 0,
                                backgroundColor: isConstitutional ? '#973DDA' : '',
                                borderColor: isConstitutional ? '#973DDA' : '#adb5bd',
                                opacity: updateCaseStatus.isPending ? 0.6 : 1
                              }}
                            />
                          </div>
                        </div>
                      </div>
                    </div>

                    {/* 3. Case Notes Card */}
                    <div style={cardStyle} className="px-3 py-2">
                      {/* Note History - only show if there are notes */}
                      {(caseNoteFeedback?.history?.length > 0 || caseNoteFeedback?.current) && (
                        <div 
                          className="mb-2"
                          style={{ 
                            maxHeight: '100px', 
                            overflowY: 'auto'
                          }}
                        >
                          {/* All notes - current first, then history */}
                          {[
                            ...(caseNoteFeedback?.current ? [{ ...caseNoteFeedback.current, isCurrent: true }] : []),
                            ...(caseNoteFeedback?.history || [])
                          ].map((note, idx, allNotes) => (
                            <div 
                              key={note.feedback_id || idx}
                              className="d-flex align-items-start gap-2 py-1"
                              style={{ 
                                borderBottom: idx < allNotes.length - 1 ? '1px solid #e9ecef' : 'none'
                              }}
                            >
                              <div className="flex-grow-1">
                                <div className="d-flex align-items-center gap-2">
                                  <span className="fw-medium" style={{ fontSize: '0.75rem', color: note.isCurrent ? '#495057' : '#6c757d' }}>
                                    {note.user_email?.split('@')[0]}
                                  </span>
                                  <span style={{ fontSize: '0.65rem', color: '#adb5bd' }}>
                                    {new Date(note.created_at).toLocaleDateString()}
                                  </span>
                                </div>
                                <div style={{ fontSize: '0.8rem', color: note.isCurrent ? '#495057' : '#6c757d' }}>
                                  {note.comment}
                                </div>
                              </div>
                              <button
                                className="btn btn-link btn-sm p-0"
                                onClick={() => handleDeleteCaseNote(note.feedback_id)}
                                disabled={deletingNoteId === note.feedback_id}
                                title="Delete note"
                                style={{ color: '#adb5bd' }}
                              >
                                {deletingNoteId === note.feedback_id ? (
                                  <Spinner size="sm" animation="border" style={{ width: '0.6rem', height: '0.6rem' }} />
                                ) : (
                                  <i className="bi bi-trash" style={{ fontSize: '0.75rem' }}></i>
                                )}
                              </button>
                            </div>
                          ))}
                        </div>
                      )}
                      
                      {/* Note input */}
                      <div className="d-flex gap-2 align-items-stretch">
                        <input
                          type="text"
                          className="form-control form-control-sm flex-grow-1"
                          placeholder="Add a note..."
                          value={caseNote}
                          onChange={(e) => setCaseNote(e.target.value)}
                          onKeyDown={(e) => e.key === 'Enter' && !e.shiftKey && caseNote.trim() && handleSaveCaseNote()}
                          style={{ 
                            fontSize: '0.8rem', 
                            borderRadius: '6px',
                            border: '1px solid #e9ecef',
                            background: 'white'
                          }}
                        />
                        <button
                          className="btn btn-sm d-flex align-items-center justify-content-center"
                          onClick={handleSaveCaseNote}
                          disabled={noteSaveStatus === 'saving' || !caseNote.trim()}
                          style={{ 
                            background: 'white',
                            color: caseNote.trim() ? '#973DDA' : '#adb5bd',
                            border: '1px solid #e9ecef',
                            borderRadius: '6px',
                            padding: '0 10px',
                            transition: 'color 0.2s ease'
                          }}
                        >
                          {noteSaveStatus === 'saving' ? (
                            <Spinner size="sm" animation="border" style={{ width: '0.7rem', height: '0.7rem' }} />
                          ) : noteSaveStatus === 'saved' ? (
                            <i className="bi bi-check" style={{ color: '#198754' }}></i>
                          ) : (
                            <i className="bi bi-send"></i>
                          )}
                        </button>
                      </div>
                    </div>
                  </div>
                );
              })()}
            </CollapsibleCard>

            {/* 2. Patient Info */}
            <CollapsibleCard title="Patient Context" icon="bi-person-vcard" defaultOpen={false}>
              <div className="row g-2 small">
                <div className="col-6 text-muted">Service Line</div><div className="col-6 fw-medium">{caseData?.service_line}</div>
                <div className="col-6 text-muted">Health System</div><div className="col-6 fw-medium">{caseData?.health_system}</div>
                <div className="col-6 text-muted">DOS</div><div className="col-6 fw-medium">{caseData?.date_of_service}</div>
                <div className="col-6 text-muted">DOB</div><div className="col-6 fw-medium">{caseData?.date_of_birth}</div>
              </div>
            </CollapsibleCard>

            {/* 3. Code Sections with Tabbed Views (All, Original, Final, Difference, Raw) */}
            <TabbedCodeSection 
              title="CPT Codes" 
              icon="bi-tags" 
              codes={cptList} 
              rawData={processedCase?.mapped_cpt_v1}
              caseId={case_id} 
              location="CPT"
              onHighlightSpan={handleHighlightSpan}
              onClearHighlight={clearHighlight}
            />

            <TabbedCodeSection 
              title="ICD Codes" 
              icon="bi-tags" 
              codes={icdList} 
              rawData={processedCase?.mapped_icd_v1}
              caseId={case_id} 
              location="ICD"
              onHighlightSpan={handleHighlightSpan}
              onClearHighlight={clearHighlight}
            />

            <TabbedCodeSection 
              title="Modifiers" 
              icon="bi-tags" 
              codes={modList} 
              rawData={processedCase?.mapped_modifier_v1}
              caseId={case_id} 
              location="MODIFIER"
              onHighlightSpan={handleHighlightSpan}
              onClearHighlight={clearHighlight}
            />

          </div>
        </div>
      </Modal.Body>
    </Modal>
  );
};

export default ValidationCaseModal;
