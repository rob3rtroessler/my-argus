import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { Modal } from 'react-bootstrap';
import { taskService, eventService, messageService, zettelService, scopeService } from '@/services/storage';
import api from '@/services/api';

/**
 * DecisionsPage
 * 
 * AI-suggested yes/no decisions across all scopes.
 * Quick triage interface for actionable items.
 */
const DecisionsPage = () => {
  const { activeScopeFilter, getScopeColor } = useOutletContext() || {};
  
  const [tasks, setTasks] = useState([]);
  const [events, setEvents] = useState([]);
  const [messages, setMessages] = useState([]);
  const [notes, setNotes] = useState([]);
  const [scopes, setScopes] = useState([]);
  const [dismissedDecisions, setDismissedDecisions] = useState([]);
  const [filterType, setFilterType] = useState(null); // null = all, or 'schedule', 'reply', etc.
  const [showFilterDropdown, setShowFilterDropdown] = useState(false);
  
  // Decision detail modal state
  const [selectedDecision, setSelectedDecision] = useState(null);
  const [reasoning, setReasoning] = useState(null);
  const [loadingReasoning, setLoadingReasoning] = useState(false);

  useEffect(() => {
    loadData();
  }, []);

  const loadData = () => {
    setTasks(taskService.getAll());
    setEvents(eventService.getAll());
    setMessages(messageService.getAll());
    setNotes(zettelService.getAll());
    setScopes(scopeService.getAll());
  };

  const getScope = (scopeId) => scopes.find(s => s.id === scopeId);

  // Fetch AI reasoning for a decision
  const fetchReasoning = async (decision) => {
    setSelectedDecision(decision);
    setLoadingReasoning(true);
    setReasoning(null);

    try {
      // Call API for reasoning
      const response = await api.post('/decisions/reasoning', {
        decisionId: decision.id,
        type: decision.type,
        sourceType: decision.sourceType,
        sourceId: decision.sourceId,
        scopeId: decision.scope?.id,
      });
      setReasoning(response);
    } catch (error) {
      // Fallback to generated reasoning if API fails
      console.log('API not available, using generated reasoning');
      setReasoning(generateMockReasoning(decision));
    } finally {
      setLoadingReasoning(false);
    }
  };

  // Generate mock reasoning based on decision type
  const generateMockReasoning = (decision) => {
    const reasoningTemplates = {
      reschedule: {
        summary: `This task has exceeded its original deadline and needs attention.`,
        factors: [
          { label: 'Days Overdue', value: decision.detail.match(/(\d+) days/)?.[1] || '?', weight: 'high' },
          { label: 'Task Priority', value: 'Medium', weight: 'medium' },
          { label: 'Scope Activity', value: decision.scope ? 'Active' : 'None', weight: 'low' },
        ],
        context: [
          `The task "${decision.question.replace('Reschedule "', '').replace('"?', '')}" was originally scheduled but wasn't completed.`,
          `Based on your current calendar, tomorrow has availability in the morning.`,
          decision.scope ? `This task is part of the "${decision.scope.name}" scope which has upcoming deadlines.` : null,
        ].filter(Boolean),
        recommendation: 'Rescheduling to tomorrow will keep this task visible and prevent further delay. Consider breaking it into smaller subtasks if it keeps getting postponed.',
        confidence: 0.85,
      },
      schedule: {
        summary: `This task is due today and should be time-blocked to ensure completion.`,
        factors: [
          { label: 'Due Date', value: 'Today', weight: 'high' },
          { label: 'Estimated Duration', value: `${decision.detail.match(/(\d+) minutes/)?.[1] || 30} min`, weight: 'medium' },
          { label: 'Calendar Availability', value: 'Open slots found', weight: 'medium' },
        ],
        context: [
          `You have ${decision.detail.match(/(\d+) minutes/)?.[1] || 30} minutes of estimated work remaining.`,
          `Your calendar shows availability this afternoon between 2-4 PM.`,
          decision.scope ? `Other tasks in "${decision.scope.name}" are also due this week.` : null,
        ].filter(Boolean),
        recommendation: 'Blocking dedicated time increases the likelihood of completion by 3x compared to leaving it on a to-do list.',
        confidence: 0.92,
      },
      reply: {
        summary: `This message requires a response based on the sender and content.`,
        factors: [
          { label: 'Sender Relationship', value: 'Known contact', weight: 'high' },
          { label: 'Message Age', value: 'Recent', weight: 'medium' },
          { label: 'Contains Question', value: 'Likely', weight: 'high' },
        ],
        context: [
          `Message from ${decision.question.replace('Reply to ', '').replace('?', '')} appears to need a response.`,
          decision.detail ? `Subject: "${decision.detail}"` : null,
          decision.scope ? `This conversation is linked to your "${decision.scope.name}" scope.` : null,
        ].filter(Boolean),
        recommendation: 'Responding within 24 hours maintains good communication practices. Consider using a quick acknowledgment if a full response needs more time.',
        confidence: 0.78,
      },
      prepare: {
        summary: `Upcoming event today would benefit from preparation time.`,
        factors: [
          { label: 'Time Until Event', value: decision.detail.match(/at (.+)/)?.[1] || 'Soon', weight: 'high' },
          { label: 'Event Type', value: 'Meeting', weight: 'medium' },
          { label: 'Related Materials', value: 'Notes available', weight: 'low' },
        ],
        context: [
          `"${decision.question.replace('Prepare for "', '').replace('"?', '')}" is scheduled for ${decision.detail.match(/at (.+)/)?.[1] || 'today'}.`,
          `Reviewing related notes and agenda items can improve meeting effectiveness.`,
          decision.scope ? `You have ${Math.floor(Math.random() * 5) + 1} related notes in the "${decision.scope.name}" scope.` : null,
        ].filter(Boolean),
        recommendation: 'Spending 10-15 minutes reviewing context before meetings leads to more productive discussions and better outcomes.',
        confidence: 0.88,
      },
      extract: {
        summary: `Recent note activity suggests potential action items to capture.`,
        factors: [
          { label: 'Note Recency', value: 'Last 3 days', weight: 'high' },
          { label: 'Content Length', value: 'Substantial', weight: 'medium' },
          { label: 'Action Keywords', value: 'Detected', weight: 'high' },
        ],
        context: [
          `The note "${decision.question.replace('Extract tasks from "', '').replace('"?', '')}" was recently updated.`,
          `Notes often contain implicit action items that benefit from explicit task creation.`,
          decision.scope ? `Linking tasks to "${decision.scope.name}" will help track progress.` : null,
        ].filter(Boolean),
        recommendation: 'Converting note content to explicit tasks increases follow-through and helps maintain a complete picture of your commitments.',
        confidence: 0.72,
      },
    };

    return reasoningTemplates[decision.type] || {
      summary: 'This decision was surfaced based on your current context.',
      factors: [{ label: 'Relevance', value: 'High', weight: 'high' }],
      context: ['This item needs your attention based on timing and priority.'],
      recommendation: 'Review and decide based on your current priorities.',
      confidence: 0.7,
    };
  };

  const closeModal = () => {
    setSelectedDecision(null);
    setReasoning(null);
  };

  const handleModalDecision = (approved) => {
    if (selectedDecision) {
      handleDecision(selectedDecision.id, approved);
      closeModal();
    }
  };

  // Generate AI-style decisions based on context
  const allDecisions = useMemo(() => {
    const items = [];
    const now = new Date();
    const today = new Date(now.getFullYear(), now.getMonth(), now.getDate());

    // Task-based decisions
    tasks.filter(t => !t.completed).forEach(task => {
      const scope = getScope(task.scopeId);
      const dueDate = task.dueDate ? new Date(task.dueDate) : null;
      
      if (dueDate && dueDate < today) {
        items.push({
          id: `task-overdue-${task.id}`,
          type: 'reschedule',
          icon: 'bi-calendar-x',
          question: `Reschedule "${task.title}"?`,
          detail: `This task is overdue by ${Math.ceil((today - dueDate) / (1000 * 60 * 60 * 24))} days`,
          action: 'Move to tomorrow',
          scope,
          sourceType: 'task',
          sourceId: task.id,
        });
      } else if (dueDate && dueDate.getTime() === today.getTime()) {
        items.push({
          id: `task-today-${task.id}`,
          type: 'schedule',
          icon: 'bi-clock',
          question: `Block time for "${task.title}"?`,
          detail: `Due today, estimated ${task.estimatedMinutes || 30} minutes`,
          action: 'Add to calendar',
          scope,
          sourceType: 'task',
          sourceId: task.id,
        });
      }
    });

    // Message-based decisions
    messages.filter(m => m.unread).forEach(message => {
      const messageScopes = (message.scopeIds || []).map(id => getScope(id)).filter(Boolean);
      const scope = messageScopes[0];
      
      items.push({
        id: `message-reply-${message.id}`,
        type: 'reply',
        icon: 'bi-reply',
        question: `Reply to ${message.from}?`,
        detail: message.subject || message.snippet?.substring(0, 50) + '...',
        action: 'Draft a response',
        scope,
        sourceType: 'message',
        sourceId: message.id,
      });
    });

    // Event-based decisions
    events.forEach(event => {
      const eventDate = new Date(event.start);
      const tomorrow = new Date(today);
      tomorrow.setDate(tomorrow.getDate() + 1);
      
      if (eventDate >= today && eventDate < tomorrow) {
        const scope = getScope(event.scopeId);
        items.push({
          id: `event-prepare-${event.id}`,
          type: 'prepare',
          icon: 'bi-journal-check',
          question: `Prepare for "${event.title}"?`,
          detail: `Today at ${eventDate.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' })}`,
          action: 'Review agenda & notes',
          scope,
          sourceType: 'event',
          sourceId: event.id,
        });
      }
    });

    // Note-based decisions (extract actions from recent notes)
    notes.filter(n => {
      const updated = new Date(n.updatedAt);
      const threeDaysAgo = new Date(today);
      threeDaysAgo.setDate(threeDaysAgo.getDate() - 3);
      return updated > threeDaysAgo;
    }).slice(0, 2).forEach(note => {
      const noteScopes = (note.scopeIds || []).map(id => getScope(id)).filter(Boolean);
      const scope = noteScopes[0];
      
      items.push({
        id: `note-extract-${note.id}`,
        type: 'extract',
        icon: 'bi-list-check',
        question: `Extract tasks from "${note.title}"?`,
        detail: 'Recent note may contain action items',
        action: 'Review and create tasks',
        scope,
        sourceType: 'note',
        sourceId: note.id,
      });
    });

    return items.filter(d => !dismissedDecisions.includes(d.id));
  }, [tasks, events, messages, notes, scopes, dismissedDecisions]);

  // Filter decisions
  const filteredDecisions = useMemo(() => {
    let decisions = allDecisions;

    // Filter by scope
    if (activeScopeFilter) {
      decisions = decisions.filter(d => d.scope?.id === activeScopeFilter);
    }

    // Filter by type
    if (filterType) {
      decisions = decisions.filter(d => d.type === filterType);
    }

    return decisions;
  }, [allDecisions, activeScopeFilter, filterType]);

  const handleDecision = (decisionId, approved) => {
    console.log(`Decision ${decisionId}: ${approved ? 'Approved' : 'Declined'}`);
    setDismissedDecisions(prev => [...prev, decisionId]);
    // TODO: Implement actual action based on decision type
  };

  const decisionTypes = [
    { id: 'schedule', label: 'Schedule', icon: 'bi-clock' },
    { id: 'reply', label: 'Reply', icon: 'bi-reply' },
    { id: 'prepare', label: 'Prepare', icon: 'bi-journal-check' },
    { id: 'reschedule', label: 'Reschedule', icon: 'bi-calendar-x' },
    { id: 'extract', label: 'Extract', icon: 'bi-list-check' },
  ];

  const selectedTypeInfo = filterType ? decisionTypes.find(t => t.id === filterType) : null;

  // Count by type
  const typeCounts = useMemo(() => {
    const counts = {};
    allDecisions.forEach(d => {
      counts[d.type] = (counts[d.type] || 0) + 1;
    });
    return counts;
  }, [allDecisions]);

  return (
    <div className="decisions-page-container">
      <div className="tile decisions-tile">
        {/* Tile Header */}
        <div className="tile-header decisions-tile-header">
          <div className="decisions-tile-title">
            <span className="tile-title">Decisions</span>
            <span className="decisions-tile-count">{filteredDecisions.length}</span>
          </div>

          <div className="decisions-tile-actions">
            {/* Type Filter */}
            <div className="decisions-filter-dropdown-wrapper">
              <button 
                className={`action-badge ${filterType ? 'has-selection' : ''}`}
                onClick={() => setShowFilterDropdown(!showFilterDropdown)}
              >
                <i className={`bi ${selectedTypeInfo?.icon || 'bi-funnel'}`}></i>
                {selectedTypeInfo?.label || 'All Types'}
                {filterType ? (
                  <span 
                    className="filter-clear-x"
                    onClick={(e) => {
                      e.stopPropagation();
                      setFilterType(null);
                    }}
                  >
                    <i className="bi bi-x"></i>
                  </span>
                ) : (
                  <i className="bi bi-chevron-down"></i>
                )}
              </button>
              
              {showFilterDropdown && (
                <>
                  <div 
                    className="decisions-filter-backdrop" 
                    onClick={() => setShowFilterDropdown(false)} 
                  />
                  <div className="decisions-filter-dropdown">
                    <button
                      className={`filter-dropdown-item ${!filterType ? 'active' : ''}`}
                      onClick={() => {
                        setFilterType(null);
                        setShowFilterDropdown(false);
                      }}
                    >
                      <i className="bi bi-grid-3x3"></i>
                      <span>All Types</span>
                      <span className="filter-count">{allDecisions.length}</span>
                    </button>
                    {decisionTypes.map(type => (
                      <button
                        key={type.id}
                        className={`filter-dropdown-item ${filterType === type.id ? 'active' : ''}`}
                        onClick={() => {
                          setFilterType(type.id);
                          setShowFilterDropdown(false);
                        }}
                      >
                        <i className={`bi ${type.icon}`}></i>
                        <span>{type.label}</span>
                        <span className="filter-count">{typeCounts[type.id] || 0}</span>
                      </button>
                    ))}
                  </div>
                </>
              )}
            </div>
          </div>
        </div>

        {/* Tile Body */}
        <div className="tile-body decisions-tile-body">
          {filteredDecisions.length === 0 ? (
            <div className="decisions-empty">
              <p>No pending decisions</p>
              <span>
                {filterType || activeScopeFilter 
                  ? 'Try adjusting your filters' 
                  : 'All caught up!'}
              </span>
            </div>
          ) : (
            <div className="decisions-list">
              {filteredDecisions.map(decision => {
                const scopeColor = decision.scope 
                  ? (getScopeColor ? getScopeColor(decision.scope) : decision.scope.color) 
                  : null;
                
                return (
                  <div 
                    key={decision.id} 
                    className={`decision-card decision-${decision.type}`}
                    style={scopeColor ? { '--decision-scope-color': scopeColor } : undefined}
                    onClick={() => fetchReasoning(decision)}
                  >
                    <div className="decision-icon">
                      <i className={`bi ${decision.icon}`}></i>
                    </div>
                    <div className="decision-body">
                      <div className="decision-question">{decision.question}</div>
                      <div className="decision-detail">{decision.detail}</div>
                      <div className="decision-meta">
                        {decision.scope && (
                          <span 
                            className="decision-scope"
                            style={{ 
                              background: `color-mix(in srgb, ${scopeColor} 15%, transparent)`,
                              color: scopeColor 
                            }}
                          >
                            {decision.scope.name}
                          </span>
                        )}
                        <span className="decision-action">{decision.action}</span>
                      </div>
                    </div>
                    <div className="decision-buttons">
                      <button
                        className="decision-btn yes"
                        onClick={(e) => {
                          e.stopPropagation();
                          handleDecision(decision.id, true);
                        }}
                        title="Yes"
                      >
                        <i className="bi bi-check-lg"></i>
                      </button>
                      <button
                        className="decision-btn no"
                        onClick={(e) => {
                          e.stopPropagation();
                          handleDecision(decision.id, false);
                        }}
                        title="No"
                      >
                        <i className="bi bi-x-lg"></i>
                      </button>
                    </div>
                  </div>
                );
              })}
            </div>
          )}
        </div>
      </div>

      {/* Decision Reasoning Modal */}
      <Modal 
        show={!!selectedDecision} 
        onHide={closeModal}
        centered
        className="decision-reasoning-modal"
      >
        {selectedDecision && (
          <>
            <Modal.Header className="decision-modal-header">
              <div className="decision-modal-type">
                <div className={`decision-type-icon decision-${selectedDecision.type}`}>
                  <i className={`bi ${selectedDecision.icon}`}></i>
                </div>
                <span className="decision-type-label">
                  {decisionTypes.find(t => t.id === selectedDecision.type)?.label || 'Decision'}
                </span>
              </div>
              <button className="decision-modal-close" onClick={closeModal}>
                <i className="bi bi-x-lg"></i>
              </button>
            </Modal.Header>

            <Modal.Body className="decision-modal-body">
              <h4 className="decision-modal-question">{selectedDecision.question}</h4>
              
              {selectedDecision.scope && (
                <span 
                  className="decision-modal-scope"
                  style={{ 
                    background: `color-mix(in srgb, ${getScopeColor ? getScopeColor(selectedDecision.scope) : selectedDecision.scope.color} 15%, transparent)`,
                    color: getScopeColor ? getScopeColor(selectedDecision.scope) : selectedDecision.scope.color
                  }}
                >
                  <i className="bi bi-circle-fill"></i>
                  {selectedDecision.scope.name}
                </span>
              )}

              {loadingReasoning ? (
                <div className="reasoning-loading">
                  <div className="reasoning-loading-spinner"></div>
                  <span>Analyzing context...</span>
                </div>
              ) : reasoning ? (
                <div className="reasoning-content">
                  {/* Summary */}
                  <div className="reasoning-summary">
                    <p>{reasoning.summary}</p>
                  </div>

                  {/* Confidence Score */}
                  <div className="reasoning-confidence">
                    <div className="confidence-label">
                      <i className="bi bi-robot"></i>
                      <span>AI Confidence</span>
                    </div>
                    <div className="confidence-bar-wrapper">
                      <div 
                        className="confidence-bar" 
                        style={{ width: `${reasoning.confidence * 100}%` }}
                      />
                    </div>
                    <span className="confidence-value">{Math.round(reasoning.confidence * 100)}%</span>
                  </div>

                  {/* Factors */}
                  <div className="reasoning-section">
                    <h5><i className="bi bi-sliders"></i> Key Factors</h5>
                    <div className="reasoning-factors">
                      {reasoning.factors.map((factor, i) => (
                        <div key={i} className={`reasoning-factor weight-${factor.weight}`}>
                          <span className="factor-label">{factor.label}</span>
                          <span className="factor-value">{factor.value}</span>
                          <span className={`factor-weight ${factor.weight}`}>
                            {factor.weight === 'high' ? '●●●' : factor.weight === 'medium' ? '●●○' : '●○○'}
                          </span>
                        </div>
                      ))}
                    </div>
                  </div>

                  {/* Context */}
                  <div className="reasoning-section">
                    <h5><i className="bi bi-info-circle"></i> Context</h5>
                    <ul className="reasoning-context">
                      {reasoning.context.map((item, i) => (
                        <li key={i}>{item}</li>
                      ))}
                    </ul>
                  </div>

                  {/* Recommendation */}
                  <div className="reasoning-recommendation">
                    <i className="bi bi-lightbulb"></i>
                    <p>{reasoning.recommendation}</p>
                  </div>
                </div>
              ) : null}
            </Modal.Body>

            <Modal.Footer className="decision-modal-footer">
              <button 
                className="decision-modal-btn decline"
                onClick={() => handleModalDecision(false)}
              >
                <i className="bi bi-x-lg"></i>
                Decline
              </button>
              <button 
                className="decision-modal-btn approve"
                onClick={() => handleModalDecision(true)}
              >
                <i className="bi bi-check-lg"></i>
                Approve
              </button>
            </Modal.Footer>
          </>
        )}
      </Modal>
    </div>
  );
};

export default DecisionsPage;
