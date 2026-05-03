/**
 * DecisionsPage - Tile-based layout for AI decisions
 * 
 * Layout:
 * - Stats tile (summary numbers)
 * - Runs tile (list of recent runs, selectable)
 * - Decisions tile (decisions for selected run)
 */

import React, { useState, useEffect, useMemo, useCallback } from 'react';
import { useOutletContext, useNavigate } from 'react-router-dom';
import { argusApi, scopesApi } from '@/services/api';
import ArgusIcon from '@/components/ArgusIcon';
import { useSession } from '@/context/SessionContext';

const DecisionsPage = () => {
  const { scopes = [], getScopeColor } = useOutletContext() || {};
  const { trackChange } = useSession();
  const navigate = useNavigate();
  
  const [runs, setRuns] = useState([]);
  const [allDecisions, setAllDecisions] = useState([]); // All decisions (pending, accepted, rejected)
  const [runDecisions, setRunDecisions] = useState([]); // Decisions for selected run
  const [selectedRunId, setSelectedRunId] = useState(null); // null = all decisions view
  const [expandedRunId, setExpandedRunId] = useState(null);
  const [expandedDecisionId, setExpandedDecisionId] = useState(null);
  const [isLoading, setIsLoading] = useState(true);
  const [isLoadingRun, setIsLoadingRun] = useState(false);
  const [error, setError] = useState(null);
  const [actioningId, setActioningId] = useState(null);

  // Fetch initial data on mount
  useEffect(() => {
    fetchData();
  }, []);

  // Fetch run decisions when a run is selected
  useEffect(() => {
    if (selectedRunId) {
      fetchRunDecisions(selectedRunId);
    } else {
      setRunDecisions([]);
    }
  }, [selectedRunId]);

  const fetchData = async () => {
    setIsLoading(true);
    setError(null);
    try {
      const [runsResult, decisionsResult] = await Promise.all([
        argusApi.getRuns(20),
        argusApi.getDecisions(100), // Get ALL decisions (pending, accepted, rejected)
      ]);
      
      // Dedupe runs
      const runsMap = new Map();
      (runsResult.runs || []).forEach(run => {
        if (!runsMap.has(run.run_id)) {
          runsMap.set(run.run_id, run);
        }
      });
      const runsList = Array.from(runsMap.values());
      setRuns(runsList);
      setAllDecisions(decisionsResult.decisions || []);
      
      // Default to the most recent run if there is one
      if (runsList.length > 0 && !selectedRunId) {
        setSelectedRunId(runsList[0].run_id);
      }
    } catch (err) {
      console.error('[DecisionsPage] Failed to fetch:', err);
      setError(err.message || 'Failed to load');
    } finally {
      setIsLoading(false);
    }
  };

  const fetchRunDecisions = async (runId) => {
    setIsLoadingRun(true);
    try {
      const result = await argusApi.getRun(runId);
      // Parse JSON fields
      const decisions = (result.decisions || []).map(d => ({
        ...d,
        proposed_entity: typeof d.proposed_entity === 'string' ? JSON.parse(d.proposed_entity) : d.proposed_entity,
        changes: typeof d.changes === 'string' ? JSON.parse(d.changes) : d.changes,
      }));
      setRunDecisions(decisions);
    } catch (err) {
      console.error('[DecisionsPage] Failed to fetch run decisions:', err);
      setRunDecisions([]);
    } finally {
      setIsLoadingRun(false);
    }
  };

  // Get scope info
  const getScopeName = (scopeId) => {
    const scope = scopes.find(s => String(s.id) === String(scopeId) || s.scope_id === scopeId);
    return scope?.name || scope?.scope_name || 'Unknown';
  };

  const getScopeColorById = (scopeId) => {
    if (!scopeId) return '#6b7280';
    const scope = scopes.find(s => String(s.id) === String(scopeId) || s.scope_id === scopeId);
    if (!scope) return '#6b7280';
    return getScopeColor ? getScopeColor(scope) : scope?.color || '#6b7280';
  };

  // Get the decisions to display based on selection
  const displayDecisions = useMemo(() => {
    if (selectedRunId) {
      // Show decisions for the selected run
      return runDecisions;
    }
    // Show ALL decisions when "All Decisions" is selected
    return allDecisions;
  }, [selectedRunId, runDecisions, allDecisions]);

  // Count pending decisions (for the sidebar badge)
  const pendingDecisions = useMemo(() => {
    return allDecisions.filter(d => d.user_action === 'pending' || !d.user_action);
  }, [allDecisions]);

  // Count pending decisions by run (for the sidebar badge)
  const pendingCountByRun = useMemo(() => {
    const counts = {};
    pendingDecisions.forEach(d => {
      counts[d.run_id] = (counts[d.run_id] || 0) + 1;
    });
    return counts;
  }, [pendingDecisions]);

  // Navigate to entity
  const handleNavigateToEntity = useCallback((decision) => {
    const entityType = decision.entity_type?.toLowerCase();
    const entityId = decision.entity_id;
    
    if (!entityId) {
      console.warn('[DecisionsPage] No entity ID to navigate to');
      return;
    }
    
    // Navigate based on entity type
    switch (entityType) {
      case 'task':
        navigate(`/tasks?taskId=${entityId}`);
        break;
      case 'event':
        navigate(`/calendar?eventId=${entityId}`);
        break;
      case 'message':
        navigate(`/messages?messageId=${entityId}`);
        break;
      case 'note':
        navigate(`/notes?noteId=${entityId}`);
        break;
      default:
        console.warn('[DecisionsPage] Unknown entity type:', entityType);
    }
  }, [navigate]);

  // Handle accept/reject
  const handleAction = async (decisionId, action) => {
    setActioningId(decisionId);
    try {
      // Find the decision from either list
      const decision = displayDecisions.find(d => d.decision_id === decisionId);
      
      const result = await argusApi.actionDecision(decisionId, action);
      
      // If accepted, track the change in the session
      if (action === 'accepted' && decision) {
        const entityAction = decision.action === 'create' ? 'create' 
          : decision.action === 'archive' ? 'delete' 
          : 'update';
        
        trackChange({
          entityType: decision.entity_type || 'task',
          entityId: result.entity_id || decision.entity_id || decisionId,
          action: entityAction,
          before: entityAction === 'create' ? null : decision.proposed_entity,
          after: entityAction === 'delete' ? null : decision.proposed_entity,
          scopeId: decision.scope_id,
        });
        
        console.log('[DecisionsPage] Tracked accepted decision:', decision.action, decision.entity_type);
      }
      
      // Update decision in all lists with new status
      const updateDecision = (d) => 
        d.decision_id === decisionId 
          ? { ...d, user_action: action, status: action, entity_id: result.entity_id || d.entity_id }
          : d;
      
      setAllDecisions(prev => prev.map(updateDecision));
      
      if (selectedRunId) {
        setRunDecisions(prev => prev.map(updateDecision));
      }
    } catch (err) {
      console.error('[DecisionsPage] Action failed:', err);
    } finally {
      setActioningId(null);
    }
  };

  // Get status style (user_action field from DB)
  const getStatusStyle = (userAction) => {
    switch (userAction) {
      case 'accepted': return { bg: '#dcfce7', color: '#166534', icon: 'bi-check-circle-fill', label: 'Accepted' };
      case 'rejected': return { bg: '#fee2e2', color: '#991b1b', icon: 'bi-x-circle-fill', label: 'Rejected' };
      case 'modified': return { bg: '#dbeafe', color: '#1e40af', icon: 'bi-pencil-fill', label: 'Modified' };
      default: return { bg: '#fef3c7', color: '#92400e', icon: 'bi-clock', label: 'Pending' };
    }
  };

  // Format time - handle timestamps that may not have timezone info
  const formatTimeAgo = (isoString) => {
    if (!isoString) return '';
    
    // Ensure the timestamp is treated as UTC if no timezone specified
    let dateStr = isoString;
    if (!dateStr.endsWith('Z') && !dateStr.includes('+') && !dateStr.includes('-', 10)) {
      dateStr = dateStr + 'Z';
    }
    
    const date = new Date(dateStr);
    
    // Check if date is valid
    if (isNaN(date.getTime())) {
      console.warn('[DecisionsPage] Invalid date:', isoString);
      return '';
    }
    
    const now = new Date();
    const diffMs = now - date;
    
    // Handle future dates (shouldn't happen but just in case)
    if (diffMs < 0) {
      return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric', hour: 'numeric', minute: '2-digit' });
    }
    
    const diffMins = Math.floor(diffMs / 60000);
    const diffHours = Math.floor(diffMs / 3600000);
    const diffDays = Math.floor(diffMs / 86400000);
    
    if (diffMins < 1) return 'just now';
    if (diffMins < 60) return `${diffMins}m ago`;
    if (diffHours < 24) return `${diffHours}h ago`;
    if (diffDays < 7) return `${diffDays}d ago`;
    return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  };

  const formatTime = (isoString) => {
    if (!isoString) return '';
    return new Date(isoString).toLocaleTimeString('en-US', { 
      hour: 'numeric', 
      minute: '2-digit' 
    });
  };

  // Action badge styles
  const getActionStyle = (action) => {
    switch (action) {
      // Task actions
      case 'create': return { bg: '#dcfce7', color: '#166534', icon: 'bi-plus-circle' };
      case 'optimize': return { bg: '#dbeafe', color: '#1e40af', icon: 'bi-sliders' };
      case 'archive': return { bg: '#f3e8ff', color: '#7c3aed', icon: 'bi-archive' };
      
      // Event actions
      case 'create_event': return { bg: '#fef3c7', color: '#92400e', icon: 'bi-calendar-plus' };
      
      // Message actions
      case 'draft_response': return { bg: '#e0f2fe', color: '#0369a1', icon: 'bi-reply' };
      case 'extract_tasks': return { bg: '#f0fdf4', color: '#15803d', icon: 'bi-list-task' };
      case 'flag_message': return { bg: '#fef9c3', color: '#a16207', icon: 'bi-flag' };
      
      default: return { bg: '#f3f4f6', color: '#374151', icon: 'bi-question-circle' };
    }
  };

  // Entity type styles
  const getEntityTypeStyle = (entityType) => {
    switch (entityType?.toLowerCase()) {
      case 'task': return { bg: '#dbeafe', color: '#1e40af', icon: 'bi-check2-square' };
      case 'event': return { bg: '#f3e8ff', color: '#7c3aed', icon: 'bi-calendar-event' };
      case 'message': return { bg: '#fce7f3', color: '#be185d', icon: 'bi-envelope' };
      case 'note': return { bg: '#fef9c3', color: '#a16207', icon: 'bi-sticky' };
      case 'sphere': return { bg: '#ccfbf1', color: '#0f766e', icon: 'bi-globe2' };
      case 'scope': return { bg: '#ffedd5', color: '#c2410c', icon: 'bi-bullseye' };
      default: return { bg: '#f3f4f6', color: '#374151', icon: 'bi-box' };
    }
  };

  if (isLoading) {
    return (
      <div className="decisions-page-v2">
        <div className="decisions-loading">
          <ArgusIcon size={48} variant="running" />
          <p>Loading decisions...</p>
        </div>
      </div>
    );
  }

  return (
    <div className="decisions-page-v2">
      <div className="decisions-main-grid">
        {/* Decisions Tile - Main content on left */}
        <div className="decisions-queue-tile tile">
          <div className="tile-header">
            <span className="tile-title">Decisions</span>
            <span className="tile-count">{displayDecisions.length}</span>
          </div>
          
          <div className="tile-body decisions-list-v2">
            {isLoadingRun ? (
              <div className="decisions-empty-state">
                <ArgusIcon size={48} variant="running" />
                <p>Loading decisions...</p>
              </div>
            ) : displayDecisions.length === 0 ? (
              <div className="decisions-empty-state">
                <ArgusIcon size={48} variant="inactive" />
                <h4>No decisions yet</h4>
                <p>{selectedRunId ? 'No decisions for this run.' : 'Run "Go Argus" to generate AI decisions.'}</p>
              </div>
            ) : (
              displayDecisions.map(decision => {
                const actionStyle = getActionStyle(decision.action);
                const entityTypeStyle = getEntityTypeStyle(decision.entity_type);
                const statusStyle = getStatusStyle(decision.user_action);
                const entity = decision.proposed_entity || {};
                const changes = decision.changes || [];
                const isActioning = actioningId === decision.decision_id;
                const scopeColor = getScopeColorById(decision.scope_id);
                const isExpanded = expandedDecisionId === decision.decision_id;
                const certaintyPct = Math.round((decision.certainty || 0.5) * 100);
                const isPending = !decision.user_action || decision.user_action === 'pending';
                const isAccepted = decision.user_action === 'accepted';
                const hasEntityId = !!decision.entity_id;
                
                return (
                  <div 
                    key={decision.decision_id} 
                    className={`decision-card-compact ${isExpanded ? 'expanded' : ''} ${!isPending ? 'resolved' : ''}`}
                    style={{ '--decision-scope-color': scopeColor }}
                  >
                    {/* Collapsed Row - Always visible */}
                    <div 
                      className="decision-row"
                      onClick={() => setExpandedDecisionId(isExpanded ? null : decision.decision_id)}
                    >
                      {/* Status badge for resolved decisions */}
                      {!isPending && (
                        <span 
                          className="decision-status-badge"
                          style={{ background: statusStyle.bg, color: statusStyle.color }}
                        >
                          <i className={`bi ${statusStyle.icon}`}></i>
                        </span>
                      )}
                      
                      {/* Action badge */}
                      <span 
                        className="decision-action-badge"
                        style={{ background: actionStyle.bg, color: actionStyle.color }}
                      >
                        <i className={`bi ${actionStyle.icon}`}></i>
                        {decision.action}
                      </span>
                      
                      {/* Entity type pill */}
                      <span 
                        className="decision-entity-pill"
                        style={{ background: entityTypeStyle.bg, color: entityTypeStyle.color }}
                      >
                        <i className={`bi ${entityTypeStyle.icon}`}></i>
                        {decision.entity_type}
                      </span>
                      
                      {/* Title */}
                      <span className="decision-title-compact">
                        {entity.title || entity.subject || `New ${decision.entity_type}`}
                      </span>
                      
                      {/* Scope badge */}
                      <span 
                        className="decision-scope-badge"
                        style={{ '--scope-color': scopeColor }}
                      >
                        {getScopeName(decision.scope_id)}
                      </span>
                      
                      {/* Certainty */}
                      <span className={`decision-certainty-badge ${certaintyPct >= 80 ? 'high' : certaintyPct >= 60 ? 'medium' : 'low'}`}>
                        {certaintyPct}%
                      </span>
                      
                      {/* Actions area */}
                      <div className="decision-inline-actions">
                        {/* Go to entity button - show whenever there's an entity_id */}
                        {hasEntityId && (
                          <button 
                            className="decision-inline-btn go-to"
                            onClick={(e) => {
                              e.stopPropagation();
                              handleNavigateToEntity(decision);
                            }}
                            title={`Go to ${decision.entity_type}`}
                          >
                            <i className="bi bi-box-arrow-up-right"></i>
                          </button>
                        )}
                        
                        {/* Accept/reject buttons for pending decisions */}
                        {isPending && (
                          <>
                            <button 
                              className={`decision-inline-btn reject ${isActioning ? 'loading' : ''}`}
                              onClick={(e) => {
                                e.stopPropagation();
                                handleAction(decision.decision_id, 'rejected');
                              }}
                              disabled={isActioning}
                              title="Reject"
                            >
                              {isActioning ? (
                                <span className="decision-btn-spinner"></span>
                              ) : (
                                <i className="bi bi-x-lg"></i>
                              )}
                            </button>
                            <button 
                              className={`decision-inline-btn accept ${isActioning ? 'loading' : ''}`}
                              onClick={(e) => {
                                e.stopPropagation();
                                handleAction(decision.decision_id, 'accepted');
                              }}
                              disabled={isActioning}
                              title="Accept"
                            >
                              {isActioning ? (
                                <span className="decision-btn-spinner"></span>
                              ) : (
                                <i className="bi bi-check-lg"></i>
                              )}
                            </button>
                          </>
                        )}
                      </div>
                      
                      {/* Expand button */}
                      <button className="decision-expand-btn">
                        <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'}`}></i>
                      </button>
                    </div>

                    {/* Expanded Content */}
                    {isExpanded && (
                      <div className="decision-expanded">
                        {/* Reasoning */}
                        <div className="decision-reasoning-compact">
                          <div className="reasoning-header">
                            <i className="bi bi-lightbulb-fill"></i>
                            <span>Reasoning</span>
                          </div>
                          <p>{decision.reasoning_summary}</p>
                        </div>

                        {/* Draft Response Preview - for draft_response action */}
                        {decision.action === 'draft_response' && (
                          <div className="decision-draft-preview">
                            <div className="draft-header">
                              <i className="bi bi-envelope-paper"></i>
                              <span>Draft Response</span>
                              {entity.tone && <span className="draft-tone-badge">{entity.tone}</span>}
                              {/* View original message button */}
                              <button 
                                className="draft-view-message-btn"
                                onClick={() => {
                                  const messageId = decision.entity_id || entity.source_message_id || entity.message_id;
                                  if (messageId) {
                                    navigate(`/messages?messageId=${messageId}`);
                                  }
                                }}
                                title="View original message"
                              >
                                <i className="bi bi-envelope-open"></i>
                                View Message
                              </button>
                            </div>
                            {entity.subject && (
                              <div className="draft-subject">
                                <strong>Subject:</strong> {entity.subject}
                              </div>
                            )}
                            <div className="draft-body-preview">
                              {entity.body || entity.draft_body || 'No draft body available'}
                            </div>
                          </div>
                        )}

                        {/* Extracted Tasks Preview - for extract_tasks action */}
                        {decision.action === 'extract_tasks' && entity.action_items_extracted?.length > 0 && (
                          <div className="decision-extracted-tasks">
                            <div className="extracted-header">
                              <i className="bi bi-list-task"></i>
                              <span>Tasks to Create ({entity.action_items_extracted.length})</span>
                            </div>
                            <ul className="extracted-tasks-list">
                              {entity.action_items_extracted.map((item, idx) => (
                                <li key={idx}>
                                  {typeof item === 'string' ? item : item.title || item.description}
                                </li>
                              ))}
                            </ul>
                          </div>
                        )}

                        {/* Changes - for optimize/update actions */}
                        {changes.length > 0 && decision.action !== 'draft_response' && (
                          <div className="decision-changes-compact">
                            <div className="changes-header">Changes</div>
                            <div className="changes-grid">
                              {changes.map((change, idx) => (
                                <div key={idx} className="change-row">
                                  <span className="change-field">{change.field}</span>
                                  <span className="change-values">
                                    <span className="change-from">{change.from ?? '—'}</span>
                                    <i className="bi bi-arrow-right"></i>
                                    <span className="change-to">{change.to ?? '—'}</span>
                                  </span>
                                </div>
                              ))}
                            </div>
                          </div>
                        )}

                        {/* Go to entity button in expanded view - show when entity exists */}
                        {hasEntityId && (
                          <div className="decision-expanded-actions">
                            <button 
                              className="decision-go-btn"
                              onClick={() => handleNavigateToEntity(decision)}
                            >
                              <i className="bi bi-box-arrow-up-right"></i>
                              View {decision.entity_type}
                            </button>
                          </div>
                        )}
                      </div>
                    )}
                  </div>
                );
              })
            )}
          </div>
        </div>

        {/* Runs Tile - Sidebar on right */}
        <div className="decisions-runs-tile tile">
          <div className="tile-header">
            <span className="tile-title">Recent Runs</span>
            <span className="tile-count">{runs.length}</span>
          </div>
          
          <div className="tile-body runs-list">
            {/* "All Decisions" option */}
            <div 
              className={`run-item ${selectedRunId === null ? 'selected' : ''}`}
              onClick={() => setSelectedRunId(null)}
            >
              <div className="run-icon all">
                <i className="bi bi-list-check"></i>
              </div>
              <div className="run-info">
                <div className="run-title">All Decisions</div>
                <div className="run-meta">
                  {allDecisions.length} total
                  {pendingDecisions.length > 0 && (
                    <span className="run-pending-badge">{pendingDecisions.length} pending</span>
                  )}
                </div>
              </div>
            </div>

            {runs.slice(0, 10).map(run => {
              const pendingCount = pendingCountByRun[run.run_id] || 0;
              const isExpanded = expandedRunId === run.run_id;
              
              return (
                <div key={run.run_id} className="run-item-wrapper">
                  <div 
                    className={`run-item ${selectedRunId === run.run_id ? 'selected' : ''} ${run.status}`}
                    onClick={() => setSelectedRunId(run.run_id)}
                  >
                    <div className={`run-icon ${run.status}`}>
                      {run.status === 'completed' ? (
                        <i className="bi bi-check-circle"></i>
                      ) : run.status === 'failed' ? (
                        <i className="bi bi-x-circle"></i>
                      ) : (
                        <i className="bi bi-hourglass-split"></i>
                      )}
                    </div>
                    <div className="run-info">
                      <div className="run-title">
                        {run.session_summary 
                          ? run.session_summary.slice(0, 40) + (run.session_summary.length > 40 ? '...' : '')
                          : `Run ${run.run_id.slice(0, 8)}`
                        }
                      </div>
                      <div className="run-meta">
                        <span>{formatTimeAgo(run.started_at || run.created_at)}</span>
                        {pendingCount > 0 && (
                          <span className="run-pending-badge">{pendingCount} pending</span>
                        )}
                      </div>
                    </div>
                    <button 
                      className="run-expand-btn"
                      onClick={(e) => {
                        e.stopPropagation();
                        setExpandedRunId(isExpanded ? null : run.run_id);
                      }}
                    >
                      <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'}`}></i>
                    </button>
                  </div>
                  
                  {/* Expanded run details */}
                  {isExpanded && (
                    <div className="run-details">
                      {/* Summary */}
                      {run.session_summary && (
                        <div className="run-summary-text">
                          {run.session_summary}
                        </div>
                      )}
                      
                      {/* Stats grid */}
                      <div className="run-stats-grid">
                        <div className="run-stat">
                          <i className="bi bi-list-task"></i>
                          <span>{run.task_count || 0} tasks</span>
                        </div>
                        <div className="run-stat">
                          <i className="bi bi-check2-all"></i>
                          <span>{run.decision_count || 0} decisions</span>
                        </div>
                        <div className="run-stat">
                          <i className="bi bi-cpu"></i>
                          <span>{run.total_tokens?.toLocaleString() || '-'} tokens</span>
                        </div>
                        <div className="run-stat">
                          <i className="bi bi-clock"></i>
                          <span>{run.ai_response_time_ms ? `${(run.ai_response_time_ms / 1000).toFixed(1)}s` : '-'}</span>
                        </div>
                      </div>
                      
                      {/* Additional details */}
                      <div className="run-detail-row">
                        <span className="run-detail-label">Model</span>
                        <span className="run-detail-value">{run.ai_model || 'Claude'}</span>
                      </div>
                      <div className="run-detail-row">
                        <span className="run-detail-label">Cost</span>
                        <span className="run-detail-value">${parseFloat(run.estimated_cost_usd || 0).toFixed(4)}</span>
                      </div>
                      <div className="run-detail-row">
                        <span className="run-detail-label">Run ID</span>
                        <span className="run-detail-value run-id-mono">{run.run_id.slice(0, 8)}</span>
                      </div>
                    </div>
                  )}
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
};

export default DecisionsPage;
