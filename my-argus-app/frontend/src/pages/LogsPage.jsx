/**
 * LogsPage - View Argus AI run history and decisions
 * 
 * Shows:
 * - List of all past runs with key metrics
 * - Expandable run details with decisions
 * - Filter/search capabilities
 */

import React, { useState, useEffect, useMemo } from 'react';
import { argusApi } from '@/services/api';
import ArgusIcon from '@/components/ArgusIcon';

const LogsPage = () => {
  const [runs, setRuns] = useState([]);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState(null);
  const [expandedRunId, setExpandedRunId] = useState(null);
  const [runDetails, setRunDetails] = useState({}); // Cache for loaded run details
  const [filter, setFilter] = useState('all'); // all, completed, failed

  // Fetch runs on mount
  useEffect(() => {
    fetchRuns();
  }, []);

  const fetchRuns = async () => {
    setIsLoading(true);
    setError(null);
    try {
      const result = await argusApi.getRuns();
      // Deduplicate runs by run_id (in case of duplicates from JOIN)
      const runsMap = new Map();
      (result.runs || []).forEach(run => {
        if (!runsMap.has(run.run_id)) {
          runsMap.set(run.run_id, run);
        }
      });
      setRuns(Array.from(runsMap.values()));
    } catch (err) {
      console.error('[LogsPage] Failed to fetch runs:', err);
      setError(err.message || 'Failed to load run history');
    } finally {
      setIsLoading(false);
    }
  };

  // Fetch run details when expanded
  const handleExpandRun = async (runId) => {
    if (expandedRunId === runId) {
      setExpandedRunId(null);
      return;
    }
    
    setExpandedRunId(runId);
    
    // Check cache first
    if (runDetails[runId]) return;
    
    try {
      const details = await argusApi.getRun(runId);
      setRunDetails(prev => ({ ...prev, [runId]: details }));
    } catch (err) {
      console.error('[LogsPage] Failed to fetch run details:', err);
    }
  };

  // Filter runs
  const filteredRuns = useMemo(() => {
    if (filter === 'all') return runs;
    return runs.filter(r => r.status === filter);
  }, [runs, filter]);

  // Format date for display
  const formatDate = (isoString) => {
    if (!isoString) return '-';
    const date = new Date(isoString);
    const now = new Date();
    const isToday = date.toDateString() === now.toDateString();
    const isYesterday = date.toDateString() === new Date(now - 86400000).toDateString();
    
    if (isToday) {
      return `Today ${date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
    } else if (isYesterday) {
      return `Yesterday ${date.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
    }
    return date.toLocaleDateString([], { month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit' });
  };

  // Get status badge
  const getStatusBadge = (status) => {
    switch (status) {
      case 'completed':
        return <span className="logs-status-badge completed"><i className="bi bi-check-circle-fill"></i> Completed</span>;
      case 'failed':
        return <span className="logs-status-badge failed"><i className="bi bi-x-circle-fill"></i> Failed</span>;
      case 'processing':
        return <span className="logs-status-badge processing"><i className="bi bi-arrow-repeat spin"></i> Processing</span>;
      default:
        return <span className="logs-status-badge">{status}</span>;
    }
  };

  return (
    <div className="logs-page">
      {/* Header */}
      <div className="logs-header">
        <div className="logs-title">
          <ArgusIcon size={28} variant="active" />
          <h1>Argus Logs</h1>
        </div>
        <p className="logs-subtitle">View past AI optimization runs and decisions</p>
      </div>

      {/* Filters */}
      <div className="logs-filters">
        <div className="filter-tabs">
          <button 
            className={`filter-tab ${filter === 'all' ? 'active' : ''}`}
            onClick={() => setFilter('all')}
          >
            All Runs
          </button>
          <button 
            className={`filter-tab ${filter === 'completed' ? 'active' : ''}`}
            onClick={() => setFilter('completed')}
          >
            Completed
          </button>
          <button 
            className={`filter-tab ${filter === 'failed' ? 'active' : ''}`}
            onClick={() => setFilter('failed')}
          >
            Failed
          </button>
        </div>
        <button className="btn btn-sm btn-outline-secondary" onClick={fetchRuns}>
          <i className="bi bi-arrow-clockwise"></i> Refresh
        </button>
      </div>

      {/* Content */}
      <div className="logs-content">
        {isLoading ? (
          <div className="logs-loading">
            <i className="bi bi-arrow-repeat spin"></i>
            <span>Loading run history...</span>
          </div>
        ) : error ? (
          <div className="logs-error">
            <i className="bi bi-exclamation-triangle"></i>
            <span>{error}</span>
            <button className="btn btn-sm btn-primary" onClick={fetchRuns}>Retry</button>
          </div>
        ) : filteredRuns.length === 0 ? (
          <div className="logs-empty">
            <ArgusIcon size={48} variant="inactive" />
            <h3>No runs yet</h3>
            <p>Click "GO ARGUS" in the session modal to optimize your tasks</p>
          </div>
        ) : (
          <div className="logs-list">
            {filteredRuns.map((run, index) => (
              <div key={`${run.run_id}-${index}`} className={`logs-run-card ${expandedRunId === run.run_id ? 'expanded' : ''}`}>
                {/* Run Summary Row */}
                <div className="run-summary" onClick={() => handleExpandRun(run.run_id)}>
                  <div className="run-time">
                    <i className="bi bi-clock"></i>
                    {formatDate(run.started_at)}
                  </div>
                  <div className="run-stats">
                    <span className="stat" title="Tasks in context">
                      <i className="bi bi-list-task"></i> {run.task_count || 0}
                    </span>
                    <span className="stat" title="Items to optimize">
                      <i className="bi bi-magic"></i> {run.optimization_count || 0}
                    </span>
                    <span className="stat" title="Tokens used">
                      <i className="bi bi-braces"></i> {(run.total_tokens || 0).toLocaleString()}
                    </span>
                    <span className="stat" title="Cost">
                      <i className="bi bi-currency-dollar"></i> {(run.estimated_cost_usd || 0).toFixed(4)}
                    </span>
                  </div>
                  {getStatusBadge(run.status)}
                  <div className="run-expand-icon">
                    <i className={`bi bi-chevron-${expandedRunId === run.run_id ? 'up' : 'down'}`}></i>
                  </div>
                </div>

                {/* Expanded Details */}
                {expandedRunId === run.run_id && (
                  <div className="run-details">
                    {!runDetails[run.run_id] ? (
                      <div className="run-details-loading">
                        <i className="bi bi-arrow-repeat spin"></i> Loading details...
                      </div>
                    ) : (
                      <RunDetailsView 
                        run={runDetails[run.run_id].run} 
                        decisions={runDetails[run.run_id].decisions || []}
                      />
                    )}
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
};

/**
 * RunDetailsView - Expanded view of a single run
 */
const RunDetailsView = ({ run, decisions }) => {
  const [activeTab, setActiveTab] = useState('decisions');

  // Parse input_context if it's a string
  const inputContext = useMemo(() => {
    if (!run?.input_context) return null;
    try {
      return typeof run.input_context === 'string' 
        ? JSON.parse(run.input_context) 
        : run.input_context;
    } catch {
      return null;
    }
  }, [run]);

  // Count decision statuses
  const decisionStats = useMemo(() => {
    const stats = { pending: 0, accepted: 0, rejected: 0 };
    decisions.forEach(d => {
      const action = d.user_action || 'pending';
      if (stats[action] !== undefined) stats[action]++;
    });
    return stats;
  }, [decisions]);

  return (
    <div className="run-details-view">
      {/* Summary Card */}
      {run?.session_summary && (
        <div className="run-summary-card">
          <h4>AI Summary</h4>
          <p>{run.session_summary}</p>
        </div>
      )}

      {/* Decision Stats */}
      <div className="run-decision-stats">
        <div className="decision-stat">
          <span className="stat-value">{decisions.length}</span>
          <span className="stat-label">Decisions</span>
        </div>
        <div className="decision-stat accepted">
          <span className="stat-value">{decisionStats.accepted}</span>
          <span className="stat-label">Accepted</span>
        </div>
        <div className="decision-stat rejected">
          <span className="stat-value">{decisionStats.rejected}</span>
          <span className="stat-label">Rejected</span>
        </div>
        <div className="decision-stat pending">
          <span className="stat-value">{decisionStats.pending}</span>
          <span className="stat-label">Pending</span>
        </div>
      </div>

      {/* Tabs */}
      <div className="run-details-tabs">
        <button 
          className={`tab ${activeTab === 'decisions' ? 'active' : ''}`}
          onClick={() => setActiveTab('decisions')}
        >
          Decisions ({decisions.length})
        </button>
        <button 
          className={`tab ${activeTab === 'context' ? 'active' : ''}`}
          onClick={() => setActiveTab('context')}
        >
          Input Context
        </button>
        <button 
          className={`tab ${activeTab === 'meta' ? 'active' : ''}`}
          onClick={() => setActiveTab('meta')}
        >
          Metadata
        </button>
      </div>

      {/* Tab Content */}
      <div className="run-details-content">
        {activeTab === 'decisions' && (
          <div className="decisions-list">
            {decisions.length === 0 ? (
              <div className="no-decisions">No decisions in this run</div>
            ) : (
              decisions.map((decision, idx) => (
                <DecisionCard key={decision.decision_id || idx} decision={decision} />
              ))
            )}
          </div>
        )}

        {activeTab === 'context' && (
          <div className="context-view">
            {inputContext ? (
              <pre className="context-json">{JSON.stringify(inputContext, null, 2)}</pre>
            ) : (
              <div className="no-context">No context data available</div>
            )}
          </div>
        )}

        {activeTab === 'meta' && (
          <div className="meta-view">
            <div className="meta-grid">
              <div className="meta-item">
                <span className="meta-label">Run ID</span>
                <span className="meta-value">{run?.run_id || '-'}</span>
              </div>
              <div className="meta-item">
                <span className="meta-label">Model</span>
                <span className="meta-value">{run?.ai_model || '-'}</span>
              </div>
              <div className="meta-item">
                <span className="meta-label">Prompt Tokens</span>
                <span className="meta-value">{(run?.prompt_tokens || 0).toLocaleString()}</span>
              </div>
              <div className="meta-item">
                <span className="meta-label">Completion Tokens</span>
                <span className="meta-value">{(run?.completion_tokens || 0).toLocaleString()}</span>
              </div>
              <div className="meta-item">
                <span className="meta-label">Response Time</span>
                <span className="meta-value">{run?.ai_response_time_ms ? `${(run.ai_response_time_ms / 1000).toFixed(1)}s` : '-'}</span>
              </div>
              <div className="meta-item">
                <span className="meta-label">Estimated Cost</span>
                <span className="meta-value">${(run?.estimated_cost_usd || 0).toFixed(4)}</span>
              </div>
              {run?.error_message && (
                <div className="meta-item error">
                  <span className="meta-label">Error</span>
                  <span className="meta-value">{run.error_message}</span>
                </div>
              )}
            </div>
          </div>
        )}
      </div>
    </div>
  );
};

/**
 * DecisionCard - Single decision display
 */
const DecisionCard = ({ decision }) => {
  const [isExpanded, setIsExpanded] = useState(false);

  // Parse proposed_entity if string
  const entity = useMemo(() => {
    if (!decision?.proposed_entity) return null;
    try {
      return typeof decision.proposed_entity === 'string'
        ? JSON.parse(decision.proposed_entity)
        : decision.proposed_entity;
    } catch {
      return null;
    }
  }, [decision]);

  // Parse changes if string
  const changes = useMemo(() => {
    if (!decision?.changes) return [];
    try {
      return typeof decision.changes === 'string'
        ? JSON.parse(decision.changes)
        : decision.changes;
    } catch {
      return [];
    }
  }, [decision]);

  const getActionBadge = (action) => {
    const colors = {
      optimize: '#3b82f6',
      create: '#10b981',
      archive: '#f59e0b',
    };
    return (
      <span className="decision-action-badge" style={{ backgroundColor: colors[action] || '#6b7280' }}>
        {action}
      </span>
    );
  };

  const getUserActionBadge = (userAction) => {
    switch (userAction) {
      case 'accepted':
        return <span className="user-action-badge accepted"><i className="bi bi-check-circle-fill"></i> Accepted</span>;
      case 'rejected':
        return <span className="user-action-badge rejected"><i className="bi bi-x-circle-fill"></i> Rejected</span>;
      default:
        return <span className="user-action-badge pending"><i className="bi bi-hourglass"></i> Pending</span>;
    }
  };

  return (
    <div className={`decision-card ${decision.user_action || 'pending'}`}>
      <div className="decision-header" onClick={() => setIsExpanded(!isExpanded)}>
        <div className="decision-title-row">
          {getActionBadge(decision.action)}
          <span className="decision-type">{decision.entity_type}</span>
          <span className="decision-title">{entity?.title || decision.entity_id || 'Untitled'}</span>
        </div>
        <div className="decision-meta">
          <span className="decision-certainty" title="AI Certainty">
            {Math.round((decision.certainty || 0) * 100)}%
          </span>
          {getUserActionBadge(decision.user_action)}
          <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'}`}></i>
        </div>
      </div>

      {isExpanded && (
        <div className="decision-details">
          <div className="decision-reasoning">
            <strong>Reasoning:</strong> {decision.reasoning_summary}
          </div>

          {changes.length > 0 && (
            <div className="decision-changes">
              <strong>Changes:</strong>
              <div className="changes-list">
                {changes.map((change, idx) => (
                  <div key={idx} className="change-item">
                    <span className="change-field">{change.field}</span>
                    <span className="change-from">{change.from ?? '(none)'}</span>
                    <span className="change-arrow">→</span>
                    <span className="change-to">{change.to ?? '(none)'}</span>
                  </div>
                ))}
              </div>
            </div>
          )}

          {entity && (
            <details className="decision-entity">
              <summary>View Full Entity</summary>
              <pre>{JSON.stringify(entity, null, 2)}</pre>
            </details>
          )}
        </div>
      )}
    </div>
  );
};

export default LogsPage;
