/**
 * ArgusSessionModal - View and manage the current Argus session
 * 
 * Shows:
 * 1. Session summary (changes tracked, scopes touched)
 * 2. Raw tracked changes (what user did)
 * 3. Assembled context preview (what AI will see - much larger)
 * 4. GO ARGUS button to trigger optimization run with narrated progress
 * 
 * Note: "Session" = local tracking, "Run" = saved to DB when GO ARGUS clicked
 */

import React, { useState, useMemo, useEffect, useCallback } from 'react';
import { Modal, Tabs, Tab } from 'react-bootstrap';
import { useSession } from '@/context/SessionContext';
import ArgusIcon from '@/components/ArgusIcon';
import { taskApiService } from '@/services/taskApiService';
import { argusApi } from '@/services/api';

// Progress steps for the narrated loading experience
const PROGRESS_STEPS = [
  { id: 'assemble', label: 'Assembling context', description: 'Gathering all tasks, events, and messages from touched scopes...' },
  { id: 'save', label: 'Saving run', description: 'Recording your run to the database for tracking...' },
  { id: 'ai', label: 'Consulting Argus AI', description: 'Sending context to AI for analysis and optimization...' },
  { id: 'process', label: 'Processing decisions', description: 'Organizing AI recommendations for your review...' },
  { id: 'complete', label: 'Ready for review', description: 'Argus has finished! Review the decisions below.' },
];

const ArgusSessionModal = ({ show, onHide, scopes = [], spheres = [] }) => {
  const { 
    sessionSummary, 
    session, 
    assembleFullContext,
    clearSession,
    optimizationQueueCount,
  } = useSession();
  
  const [activeTab, setActiveTab] = useState('summary');
  const [isClearing, setIsClearing] = useState(false);
  const [isLoading, setIsLoading] = useState(false);
  const [isOptimizing, setIsOptimizing] = useState(false);
  const [currentStep, setCurrentStep] = useState(null); // Current progress step
  const [stepStartTime, setStepStartTime] = useState(null);
  const [aiResponse, setAiResponse] = useState(null);
  const [aiError, setAiError] = useState(null);
  const [savedRunId, setSavedRunId] = useState(null);
  const [thinkingSteps, setThinkingSteps] = useState([]); // AI's thinking narration
  const [visibleThinkingCount, setVisibleThinkingCount] = useState(0); // For animation
  const [contextData, setContextData] = useState({
    tasks: [],
    events: [],
    messages: [],
  });
  
  // Fetch tasks when modal opens (to get full context for touched scopes)
  useEffect(() => {
    if (show && session.touchedScopeIds.size > 0) {
      setIsLoading(true);
      
      // Fetch tasks for all touched scopes
      Promise.all([
        taskApiService.getAll({ include_completed: true }),
        // TODO: Add event and message fetching when those services exist
        // eventApiService.getAllEvents(),
        // messageApiService.getAllMessages(),
      ])
        .then(([tasksResult]) => {
          setContextData({
            tasks: tasksResult || [],
            events: [], // TODO
            messages: [], // TODO
          });
        })
        .catch(err => {
          console.error('[ArgusSessionModal] Failed to fetch context data:', err);
        })
        .finally(() => {
          setIsLoading(false);
        });
    }
  }, [show, session.touchedScopeIds.size]);
  
  // Reset AI response when modal closes
  useEffect(() => {
    if (!show) {
      setAiResponse(null);
      setAiError(null);
    }
  }, [show]);
  
  // Assemble the full context (this is what AI will see)
  const fullContext = useMemo(() => {
    if (!show || isLoading) return null;
    return assembleFullContext(scopes, spheres, contextData.tasks, contextData.events, contextData.messages);
  }, [show, isLoading, scopes, spheres, contextData, assembleFullContext]);
  
  // Calculate context size estimates
  const contextStats = useMemo(() => {
    if (!fullContext) return null;
    
    const jsonSize = JSON.stringify(fullContext).length;
    const estimatedTokens = Math.ceil(jsonSize / 4); // Rough estimate: ~4 chars per token
    const estimatedCost = (estimatedTokens / 1000000) * 2.50; // GPT-4o input price
    
    return {
      jsonSize,
      estimatedTokens,
      estimatedCost: estimatedCost.toFixed(4),
      scopeCount: fullContext.scopes?.length || 0,
      taskCount: fullContext.scopes?.reduce((sum, s) => sum + (s.all_tasks?.length || 0), 0) || 0,
      eventCount: fullContext.scopes?.reduce((sum, s) => sum + (s.all_events?.length || 0), 0) || 0,
    };
  }, [fullContext]);
  
  const handleClearSession = () => {
    if (window.confirm('Clear this session? All tracked changes will be lost.')) {
      setIsClearing(true);
      clearSession();
      setTimeout(() => {
        setIsClearing(false);
        onHide();
      }, 300);
    }
  };
  
  // Helper to update current step with timing
  const goToStep = useCallback((stepId) => {
    setCurrentStep(stepId);
    setStepStartTime(Date.now());
    console.log(`[Argus] Step: ${stepId}`);
  }, []);

  const handleGoArgus = async () => {
    if (!fullContext) return;
    
    console.log('🚀 GO ARGUS!');
    console.log('Full context for AI:', fullContext);
    
    setIsOptimizing(true);
    setAiError(null);
    setAiResponse(null);
    setSavedRunId(null);
    setThinkingSteps([]);
    setVisibleThinkingCount(0);
    
    try {
      // Step 1: Assemble context (already done, but show the step)
      goToStep('assemble');
      await new Promise(r => setTimeout(r, 600)); // Brief pause to show step
      
      // Step 2: Save run to database
      goToStep('save');
      const runResult = await argusApi.createRun(fullContext);
      console.log('📝 Run created:', runResult);
      setSavedRunId(runResult.run_id);
      
      // Step 3: Stream AI response with real-time thinking
      goToStep('ai');
      
      await new Promise((resolve, reject) => {
        const cleanup = argusApi.streamOptimization(
          runResult.run_id,
          fullContext,
          {
            onThinking: (data) => {
              // Real-time thinking from Claude - add to list and make visible immediately
              console.log('💭 Thinking:', data.content);
              setThinkingSteps(prev => [...prev, data.content]);
              setVisibleThinkingCount(prev => prev + 1);
              
              // Once we get first thinking, switch to process step
              goToStep('process');
            },
            onComplete: (data) => {
              console.log('🤖 AI Complete:', data);
              
              // Brief pause then show complete
              goToStep('complete');
              setAiResponse(data);
              
              // Clear the session since it's been submitted successfully
              clearSession();
              console.log('✅ Session cleared, starting fresh for next run');
              
              // After a moment, switch to decisions tab
              setTimeout(() => {
                setActiveTab('decisions');
                setCurrentStep(null);
                setIsOptimizing(false);
              }, 1500);
              
              resolve(data);
            },
            onError: (data) => {
              console.error('❌ Stream error:', data);
              reject(new Error(data.message));
            },
          }
        );
        
        // Store cleanup function in case we need to abort
        // (could be used if modal is closed during streaming)
      });
      
    } catch (err) {
      console.error('❌ AI Error:', err);
      setAiError(err.message || 'Failed to get AI response');
      setCurrentStep(null);
      setIsOptimizing(false);
    }
  };
  
  // Handle decision accept/reject
  const handleDecisionAction = async (decisionId, action) => {
    try {
      await argusApi.actionDecision(decisionId, action);
      // Update local state to reflect the action
      setAiResponse(prev => ({
        ...prev,
        decisions: prev.decisions.map(d => 
          d.decision_id === decisionId ? { ...d, user_action: action } : d
        ),
      }));
    } catch (err) {
      console.error('Failed to action decision:', err);
    }
  };
  
  // Format timestamp for display
  const formatTime = (isoString) => {
    if (!isoString) return '-';
    const date = new Date(isoString);
    return date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
  };
  
  const formatDateTime = (isoString) => {
    if (!isoString) return '-';
    const date = new Date(isoString);
    return date.toLocaleString([], { 
      month: 'short', 
      day: 'numeric',
      hour: '2-digit', 
      minute: '2-digit' 
    });
  };
  
  // Get scope name by ID
  const getScopeName = (scopeId) => {
    const scope = scopes.find(s => s.id === scopeId);
    return scope?.name || scopeId || 'Unknown';
  };
  
  // Get action badge color
  const getActionColor = (action) => {
    switch (action) {
      case 'create': return '#10b981';
      case 'update': return '#3b82f6';
      case 'delete': return '#ef4444';
      default: return '#6b7280';
    }
  };

  return (
    <Modal 
      show={show} 
      onHide={onHide} 
      size="lg"
      centered
      className="argus-session-modal"
    >
      <Modal.Header closeButton>
        <Modal.Title className="d-flex align-items-center gap-2">
          <ArgusIcon size={24} variant={optimizationQueueCount > 0 ? 'running' : 'active'} />
          <span>Argus Session</span>
          <span className="session-id-badge">#{sessionSummary.sessionId?.slice(0, 8)}</span>
        </Modal.Title>
      </Modal.Header>
      
      <Modal.Body style={{ maxHeight: '70vh', overflow: 'hidden', display: 'flex', flexDirection: 'column' }}>
        {/* Summary Cards */}
        <div className="session-summary-cards">
          <div className="summary-card">
            <div className="summary-card-value">{sessionSummary.changeCount}</div>
            <div className="summary-card-label">Changes Tracked</div>
          </div>
          <div className="summary-card">
            <div className="summary-card-value">{optimizationQueueCount}</div>
            <div className="summary-card-label">To Optimize</div>
          </div>
          <div className="summary-card">
            <div className="summary-card-value">{sessionSummary.touchedScopeCount}</div>
            <div className="summary-card-label">Scopes Touched</div>
          </div>
          <div className="summary-card">
            <div className="summary-card-value">{contextStats?.estimatedTokens?.toLocaleString() || '-'}</div>
            <div className="summary-card-label">Est. Tokens</div>
          </div>
        </div>
        
        {/* Tabs */}
        <Tabs activeKey={activeTab} onSelect={setActiveTab} className="session-tabs mb-3">
          <Tab eventKey="summary" title="Summary">
            <div className="tab-content-scroll">
              <div className="session-info-section">
                <h6>Session Info</h6>
                <div className="info-grid">
                  <div className="info-item">
                    <span className="info-label">Started</span>
                    <span className="info-value">{formatDateTime(sessionSummary.startedAt)}</span>
                  </div>
                  <div className="info-item">
                    <span className="info-label">Last Activity</span>
                    <span className="info-value">{formatDateTime(sessionSummary.lastActivityAt)}</span>
                  </div>
                  <div className="info-item">
                    <span className="info-label">Status</span>
                    <span className="info-value status-badge">{sessionSummary.status}</span>
                  </div>
                </div>
              </div>
              
              <div className="session-info-section">
                <h6>Change Breakdown</h6>
                <div className="info-grid">
                  <div className="info-item">
                    <span className="info-label">Creates</span>
                    <span className="info-value" style={{ color: '#10b981' }}>{sessionSummary.stats?.creates || 0}</span>
                  </div>
                  <div className="info-item">
                    <span className="info-label">Updates</span>
                    <span className="info-value" style={{ color: '#3b82f6' }}>{sessionSummary.stats?.updates || 0}</span>
                  </div>
                  <div className="info-item">
                    <span className="info-label">Deletes</span>
                    <span className="info-value" style={{ color: '#ef4444' }}>{sessionSummary.stats?.deletes || 0}</span>
                  </div>
                </div>
              </div>
              
              {contextStats && (
                <div className="session-info-section">
                  <h6>Context Preview</h6>
                  <p className="text-muted small mb-2">
                    This is what Argus will see when you click GO - includes all items in touched scopes for full awareness.
                  </p>
                  <div className="info-grid">
                    <div className="info-item">
                      <span className="info-label">Scopes</span>
                      <span className="info-value">{contextStats.scopeCount}</span>
                    </div>
                    <div className="info-item">
                      <span className="info-label">Tasks</span>
                      <span className="info-value">{contextStats.taskCount}</span>
                    </div>
                    <div className="info-item">
                      <span className="info-label">Events</span>
                      <span className="info-value">{contextStats.eventCount}</span>
                    </div>
                    <div className="info-item">
                      <span className="info-label">Est. Cost</span>
                      <span className="info-value">${contextStats.estimatedCost}</span>
                    </div>
                  </div>
                </div>
              )}
            </div>
          </Tab>
          
          <Tab eventKey="changes" title={`Changes (${sessionSummary.changeCount})`}>
            <div className="tab-content-scroll">
              {session.changeLog.length === 0 ? (
                <div className="empty-state">
                  <ArgusIcon size={32} variant="inactive" />
                  <p>No changes tracked yet</p>
                  <span className="text-muted small">Create, edit, or delete items to start tracking</span>
                </div>
              ) : (
                <div className="change-log">
                  {[...session.changeLog].reverse().map((change, idx) => (
                    <div key={change.id} className="change-item">
                      <div className="change-header">
                        <span 
                          className="change-action-badge"
                          style={{ backgroundColor: getActionColor(change.action) }}
                        >
                          {change.action}
                        </span>
                        <span className="change-entity-type">{change.entityType}</span>
                        <span className="change-time">{formatTime(change.timestamp)}</span>
                      </div>
                      <div className="change-details">
                        <span className="change-title">
                          {change.after?.title || change.before?.title || `ID: ${change.entityId}`}
                        </span>
                        {change.scopeId && (
                          <span className="change-scope">in {getScopeName(change.scopeId)}</span>
                        )}
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </Tab>
          
          <Tab eventKey="context" title="Full Context">
            <div className="tab-content-scroll">
              <div className="context-explanation">
                <p className="text-muted small mb-2">
                  <strong>This is what Argus will see.</strong> For each scope you touched, 
                  we include ALL tasks, events, and messages - not just your changes. 
                  This gives Argus the full picture to make intelligent suggestions.
                </p>
              </div>
              {isLoading ? (
                <div className="empty-state">
                  <i className="bi bi-arrow-repeat spin" style={{ fontSize: '1.5rem' }}></i>
                  <p>Loading context...</p>
                </div>
              ) : session.touchedScopeIds.size === 0 ? (
                <div className="empty-state">
                  <ArgusIcon size={32} variant="inactive" />
                  <p>No scopes touched yet</p>
                  <span className="text-muted small">Edit a task, event, or message to start building context</span>
                </div>
              ) : (
                <pre className="context-json">
                  {fullContext ? JSON.stringify(fullContext, null, 2) : 'No context available'}
                </pre>
              )}
            </div>
          </Tab>
          
          <Tab eventKey="decisions" title={`Decisions${aiResponse?.decisions?.length ? ` (${aiResponse.decisions.length})` : ''}`}>
            <div className="tab-content-scroll">
              {isOptimizing && currentStep ? (
                <div className="argus-progress-container">
                  <div className="argus-progress-header">
                    <ArgusIcon size={48} variant="running" className="argus-working" />
                    <h5>Argus is working...</h5>
                  </div>
                  
                  {/* Main progress steps */}
                  <div className="argus-steps">
                    {PROGRESS_STEPS.map((step, idx) => {
                      const currentIdx = PROGRESS_STEPS.findIndex(s => s.id === currentStep);
                      const isComplete = idx < currentIdx;
                      const isCurrent = step.id === currentStep;
                      const isPending = idx > currentIdx;
                      
                      return (
                        <div 
                          key={step.id} 
                          className={`argus-step ${isComplete ? 'complete' : ''} ${isCurrent ? 'current' : ''} ${isPending ? 'pending' : ''}`}
                        >
                          <div className="step-indicator">
                            {isComplete ? (
                              <i className="bi bi-check-circle-fill"></i>
                            ) : isCurrent ? (
                              <div className="step-spinner"></div>
                            ) : (
                              <div className="step-dot"></div>
                            )}
                          </div>
                          <div className="step-content">
                            <div className="step-label">{step.label}</div>
                            {isCurrent && step.id !== 'process' && (
                              <div className="step-description">{step.description}</div>
                            )}
                          </div>
                        </div>
                      );
                    })}
                  </div>
                  
                  {/* AI Thinking Steps - shown during 'ai' and 'process' phases */}
                  {(currentStep === 'ai' || currentStep === 'process') && (
                    <div className="argus-thinking-container">
                      <div className="thinking-header">
                        <i className="bi bi-lightbulb"></i>
                        <span>
                          {thinkingSteps.length === 0 
                            ? 'Waiting for Argus to start thinking...' 
                            : 'Argus is analyzing...'}
                        </span>
                      </div>
                      <div className="thinking-steps">
                        {thinkingSteps.map((step, idx) => (
                          <div 
                            key={idx} 
                            className={`thinking-step ${idx === thinkingSteps.length - 1 ? 'current' : 'complete'}`}
                          >
                            <div className="thinking-step-icon">
                              {idx === thinkingSteps.length - 1 && currentStep !== 'complete' ? (
                                <div className="thinking-spinner"></div>
                              ) : (
                                <i className="bi bi-check-circle-fill"></i>
                              )}
                            </div>
                            <span className="thinking-step-text">{step}</span>
                          </div>
                        ))}
                        {thinkingSteps.length === 0 && (
                          <div className="thinking-step current">
                            <div className="thinking-step-icon">
                              <div className="thinking-spinner"></div>
                            </div>
                            <span className="thinking-step-text text-muted">Connecting to Claude AI...</span>
                          </div>
                        )}
                      </div>
                    </div>
                  )}
                  
                  {savedRunId && (
                    <div className="session-saved-badge">
                      <i className="bi bi-database-check"></i>
                      Run saved: #{savedRunId.slice(0, 8)}
                    </div>
                  )}
                </div>
              ) : aiError ? (
                <div className="empty-state" style={{ color: '#ef4444' }}>
                  <i className="bi bi-exclamation-triangle" style={{ fontSize: '2rem' }}></i>
                  <p>Optimization Failed</p>
                  <span className="text-muted small">{aiError}</span>
                </div>
              ) : aiResponse ? (
                <div className="decisions-container">
                  {/* Summary */}
                  <div className="ai-summary-card">
                    <h6>Session Summary</h6>
                    <p>{aiResponse.session_summary}</p>
                    {aiResponse.usage && (
                      <div className="usage-info">
                        <span>Tokens: {aiResponse.usage.total_tokens?.toLocaleString()}</span>
                        <span>Cost: ${aiResponse.usage.estimated_cost_usd?.toFixed(4)}</span>
                      </div>
                    )}
                    {savedRunId && (
                      <div className="usage-info">
                        <span>Run: #{savedRunId.slice(0, 8)}</span>
                      </div>
                    )}
                  </div>
                  
                  {/* Warnings */}
                  {aiResponse.warnings?.length > 0 && (
                    <div className="ai-warnings">
                      {aiResponse.warnings.map((warning, idx) => (
                        <div key={idx} className="warning-item">
                          <i className="bi bi-exclamation-triangle"></i>
                          {warning}
                        </div>
                      ))}
                    </div>
                  )}
                  
                  {/* Decisions */}
                  <div className="decisions-list">
                    <h6>Decisions ({aiResponse.decisions?.length || 0})</h6>
                    {aiResponse.decisions?.map((decision, idx) => (
                      <div key={decision.decision_id || idx} className="decision-card">
                        <div className="decision-header">
                          <span className={`decision-action action-${decision.action}`}>
                            {decision.action}
                          </span>
                          <span className="decision-type">{decision.entity_type}</span>
                          <span className="decision-certainty" title="Certainty score">
                            {Math.round(decision.certainty * 100)}%
                          </span>
                        </div>
                        <div className="decision-title">
                          {decision.entity?.title || decision.entity?.subject || `ID: ${decision.entity_id}`}
                        </div>
                        <div className="decision-reasoning">
                          {decision.reasoning_summary}
                        </div>
                        {decision.changes?.length > 0 && (
                          <div className="decision-changes">
                            {decision.changes.map((change, cidx) => (
                              <div key={cidx} className="change-diff">
                                <span className="change-field">{change.field}:</span>
                                <span className="change-from">{change.from ?? '(none)'}</span>
                                <span className="change-arrow">→</span>
                                <span className="change-to">{change.to ?? '(none)'}</span>
                              </div>
                            ))}
                          </div>
                        )}
                        <div className="decision-actions">
                          {decision.user_action === 'accepted' ? (
                            <span className="decision-status accepted">
                              <i className="bi bi-check-circle-fill"></i> Accepted
                            </span>
                          ) : decision.user_action === 'rejected' ? (
                            <span className="decision-status rejected">
                              <i className="bi bi-x-circle-fill"></i> Rejected
                            </span>
                          ) : (
                            <>
                              <button 
                                className="btn btn-sm btn-success" 
                                title="Accept this decision"
                                onClick={() => handleDecisionAction(decision.decision_id, 'accepted')}
                              >
                                <i className="bi bi-check"></i> Accept
                              </button>
                              <button 
                                className="btn btn-sm btn-outline-secondary" 
                                title="Reject this decision"
                                onClick={() => handleDecisionAction(decision.decision_id, 'rejected')}
                              >
                                <i className="bi bi-x"></i> Reject
                              </button>
                            </>
                          )}
                        </div>
                      </div>
                    ))}
                  </div>
                </div>
              ) : (
                <div className="empty-state">
                  <ArgusIcon size={32} variant="inactive" />
                  <p>No decisions yet</p>
                  <span className="text-muted small">Click "GO ARGUS" to get AI optimizations</span>
                </div>
              )}
            </div>
          </Tab>
        </Tabs>
      </Modal.Body>
      
      <Modal.Footer className="session-modal-footer">
        <button 
          className="btn btn-outline-secondary btn-sm"
          onClick={handleClearSession}
          disabled={isClearing || sessionSummary.changeCount === 0}
        >
          <i className="bi bi-trash me-1"></i>
          Clear Session
        </button>
        
        <div className="footer-spacer" />
        
        <button 
          className="btn btn-primary argus-go-btn"
          onClick={handleGoArgus}
          disabled={isOptimizing || (sessionSummary.changeCount === 0 && optimizationQueueCount === 0)}
        >
          {isOptimizing ? (
            <>
              <i className="bi bi-arrow-repeat spin"></i>
              <span>Thinking...</span>
            </>
          ) : (
            <>
              <ArgusIcon size={18} variant="running" />
              <span>GO ARGUS</span>
              {contextStats && (
                <span className="token-estimate">~{contextStats.estimatedTokens?.toLocaleString()} tokens</span>
              )}
            </>
          )}
        </button>
      </Modal.Footer>
    </Modal>
  );
};

export default ArgusSessionModal;
