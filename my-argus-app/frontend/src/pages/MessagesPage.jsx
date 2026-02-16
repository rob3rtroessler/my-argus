import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';
import { messageService, scopeService } from '@/services/storage';

/**
 * MessagesPage
 * 
 * Unified inbox for all communication channels:
 * - Email (multiple accounts)
 * - LinkedIn
 * - SMS/Text
 * - Other platforms
 * 
 * Tile-based layout with source and tag filtering.
 */

// Message source definitions with icons and colors
const MESSAGE_SOURCES = {
  email: { 
    id: 'email', 
    label: 'Email', 
    icon: 'bi-envelope', 
    iconFill: 'bi-envelope-fill',
    color: '#6b7280' 
  },
  gmail: { 
    id: 'email', 
    label: 'Email', 
    icon: 'bi-envelope', 
    iconFill: 'bi-envelope-fill',
    color: '#6b7280' 
  },
  outlook: { 
    id: 'email', 
    label: 'Email', 
    icon: 'bi-envelope', 
    iconFill: 'bi-envelope-fill',
    color: '#6b7280' 
  },
  linkedin: { 
    id: 'linkedin', 
    label: 'LinkedIn', 
    icon: 'bi-linkedin', 
    iconFill: 'bi-linkedin',
    color: '#6b7280' 
  },
  sms: { 
    id: 'sms', 
    label: 'Text', 
    icon: 'bi-chat-left-text', 
    iconFill: 'bi-chat-left-text-fill',
    color: '#6b7280' 
  },
  slack: { 
    id: 'slack', 
    label: 'Slack', 
    icon: 'bi-slack', 
    iconFill: 'bi-slack',
    color: '#6b7280' 
  },
  whatsapp: { 
    id: 'whatsapp', 
    label: 'WhatsApp', 
    icon: 'bi-whatsapp', 
    iconFill: 'bi-whatsapp',
    color: '#6b7280' 
  },
};

// Draft Context Widget - Compact, expandable AI context visualization
const DraftContextWidget = ({ messageScopes = [], getScopeColor }) => {
  const [isExpanded, setIsExpanded] = useState(false);
  const [expandedSection, setExpandedSection] = useState(null);
  const [expandedContextField, setExpandedContextField] = useState(null);

  // Dynamic content weights (relative to each other, total = 100%)
  // Context is ALWAYS 100% - it's foundational, not weighted
  const dynamicWeights = {
    conversation: 40,
    emails: 28,
    tasks: 15,
    calendar: 10,
    notes: 7,
  };

  const toggleSection = (section) => {
    setExpandedSection(expandedSection === section ? null : section);
    setExpandedContextField(null);
  };

  const toggleContextField = (field) => {
    setExpandedContextField(expandedContextField === field ? null : field);
  };

  // Mock context data - would come from actual scope/sphere data
  const contextFields = {
    principles: [
      { scope: 'Wedding', items: ['Be gracious and warm', 'Keep responses concise', 'Always confirm details'] },
      { scope: 'Global', items: ['Be professional yet friendly', 'Proofread before sending', 'Respond within 24 hours'] },
    ],
    intentions: [
      { scope: 'Wedding', items: ['Create a memorable celebration', 'Stay within budget', 'Keep stress low'] },
    ],
    styles: [
      { scope: 'Wedding', items: ['Warm and personal tone', 'Use German greetings when appropriate'] },
      { scope: 'Global', items: ['Professional but approachable', 'Clear and direct'] },
    ],
    reasoning: [
      { scope: 'Wedding', items: ['Vendor relationships are key', 'Family dynamics to consider'] },
    ],
    references: [
      { scope: 'Wedding', items: ['Budget spreadsheet', 'Guest list doc', 'Venue contract'] },
      { scope: 'Global', items: ['Email signature template', 'Calendar availability'] },
    ],
  };

  return (
    <div className="draft-widget">
      {/* Collapsed View - Always visible */}
      <div className="draft-widget-header" onClick={() => setIsExpanded(!isExpanded)}>
        <div className="draft-widget-title">
          <i className="bi bi-stars"></i>
          <span>Generate Draft</span>
        </div>
        
        {/* Weight distribution bar - dynamic content only */}
        <div className="draft-weight-bar">
          <div className="weight-segment conversation" style={{ width: `${dynamicWeights.conversation}%` }} title="This conversation: 40%"></div>
          <div className="weight-segment emails" style={{ width: `${dynamicWeights.emails}%` }} title="Emails: 28%"></div>
          <div className="weight-segment tasks" style={{ width: `${dynamicWeights.tasks}%` }} title="Tasks: 15%"></div>
          <div className="weight-segment calendar" style={{ width: `${dynamicWeights.calendar}%` }} title="Calendar: 10%"></div>
          <div className="weight-segment notes" style={{ width: `${dynamicWeights.notes}%` }} title="Notes: 7%"></div>
        </div>

        <i className={`bi ${isExpanded ? 'bi-chevron-up' : 'bi-chevron-down'} draft-widget-toggle`}></i>
      </div>

      {/* Expanded View */}
      {isExpanded && (
        <div className="draft-widget-body">
          {/* Foundation Context - Always 100% */}
          <div className="context-foundation">
            <div className="foundation-header">
              <span className="foundation-label">Foundation Context</span>
              <span className="foundation-badge">Always Active</span>
            </div>
            <div className="context-fields">
              <div 
                className={`context-field ${expandedContextField === 'principles' ? 'expanded' : ''}`}
                onClick={() => toggleContextField('principles')}
              >
                <i className="bi bi-signpost-2"></i>
                <span>Principles</span>
                <span className="field-count">{contextFields.principles.reduce((acc, s) => acc + s.items.length, 0)}</span>
                <i className={`bi bi-chevron-${expandedContextField === 'principles' ? 'up' : 'down'} field-toggle`}></i>
              </div>
              {expandedContextField === 'principles' && (
                <div className="context-field-detail">
                  {contextFields.principles.map((group, idx) => (
                    <div key={idx} className="field-group">
                      <span className="field-group-label">{group.scope}</span>
                      {group.items.map((item, i) => (
                        <div key={i} className="field-item">• {item}</div>
                      ))}
                    </div>
                  ))}
                </div>
              )}

              <div 
                className={`context-field ${expandedContextField === 'intentions' ? 'expanded' : ''}`}
                onClick={() => toggleContextField('intentions')}
              >
                <i className="bi bi-bullseye"></i>
                <span>Intentions</span>
                <span className="field-count">{contextFields.intentions.reduce((acc, s) => acc + s.items.length, 0)}</span>
                <i className={`bi bi-chevron-${expandedContextField === 'intentions' ? 'up' : 'down'} field-toggle`}></i>
              </div>
              {expandedContextField === 'intentions' && (
                <div className="context-field-detail">
                  {contextFields.intentions.map((group, idx) => (
                    <div key={idx} className="field-group">
                      <span className="field-group-label">{group.scope}</span>
                      {group.items.map((item, i) => (
                        <div key={i} className="field-item">• {item}</div>
                      ))}
                    </div>
                  ))}
                </div>
              )}

              <div 
                className={`context-field ${expandedContextField === 'styles' ? 'expanded' : ''}`}
                onClick={() => toggleContextField('styles')}
              >
                <i className="bi bi-palette"></i>
                <span>Styles</span>
                <span className="field-count">{contextFields.styles.reduce((acc, s) => acc + s.items.length, 0)}</span>
                <i className={`bi bi-chevron-${expandedContextField === 'styles' ? 'up' : 'down'} field-toggle`}></i>
              </div>
              {expandedContextField === 'styles' && (
                <div className="context-field-detail">
                  {contextFields.styles.map((group, idx) => (
                    <div key={idx} className="field-group">
                      <span className="field-group-label">{group.scope}</span>
                      {group.items.map((item, i) => (
                        <div key={i} className="field-item">• {item}</div>
                      ))}
                    </div>
                  ))}
                </div>
              )}

              <div 
                className={`context-field ${expandedContextField === 'reasoning' ? 'expanded' : ''}`}
                onClick={() => toggleContextField('reasoning')}
              >
                <i className="bi bi-lightbulb"></i>
                <span>Reasoning</span>
                <span className="field-count">{contextFields.reasoning.reduce((acc, s) => acc + s.items.length, 0)}</span>
                <i className={`bi bi-chevron-${expandedContextField === 'reasoning' ? 'up' : 'down'} field-toggle`}></i>
              </div>
              {expandedContextField === 'reasoning' && (
                <div className="context-field-detail">
                  {contextFields.reasoning.map((group, idx) => (
                    <div key={idx} className="field-group">
                      <span className="field-group-label">{group.scope}</span>
                      {group.items.map((item, i) => (
                        <div key={i} className="field-item">• {item}</div>
                      ))}
                    </div>
                  ))}
                </div>
              )}

              <div 
                className={`context-field ${expandedContextField === 'references' ? 'expanded' : ''}`}
                onClick={() => toggleContextField('references')}
              >
                <i className="bi bi-link-45deg"></i>
                <span>References</span>
                <span className="field-count">{contextFields.references.reduce((acc, s) => acc + s.items.length, 0)}</span>
                <i className={`bi bi-chevron-${expandedContextField === 'references' ? 'up' : 'down'} field-toggle`}></i>
              </div>
              {expandedContextField === 'references' && (
                <div className="context-field-detail">
                  {contextFields.references.map((group, idx) => (
                    <div key={idx} className="field-group">
                      <span className="field-group-label">{group.scope}</span>
                      {group.items.map((item, i) => (
                        <div key={i} className="field-item">• {item}</div>
                      ))}
                    </div>
                  ))}
                </div>
              )}
            </div>
          </div>

          {/* Dynamic Content Legend */}
          <div className="dynamic-content-section">
            <div className="dynamic-header">
              <span className="dynamic-label">Dynamic Content</span>
              <span className="dynamic-sublabel">Weighted by relevance</span>
            </div>
            <div className="draft-weight-legend">
              <div className={`legend-item ${expandedSection === 'conversation' ? 'active' : ''}`} onClick={() => toggleSection('conversation')}>
                <span className="legend-color conversation"></span>
                <span className="legend-label">Conversation</span>
                <span className="legend-percent">40%</span>
              </div>
              <div className={`legend-item ${expandedSection === 'emails' ? 'active' : ''}`} onClick={() => toggleSection('emails')}>
                <span className="legend-color emails"></span>
                <span className="legend-label">Emails</span>
                <span className="legend-value">47</span>
                <span className="legend-percent">28%</span>
              </div>
              <div className={`legend-item ${expandedSection === 'tasks' ? 'active' : ''}`} onClick={() => toggleSection('tasks')}>
                <span className="legend-color tasks"></span>
                <span className="legend-label">Tasks</span>
                <span className="legend-value">18</span>
                <span className="legend-percent">15%</span>
              </div>
              <div className={`legend-item ${expandedSection === 'calendar' ? 'active' : ''}`} onClick={() => toggleSection('calendar')}>
                <span className="legend-color calendar"></span>
                <span className="legend-label">Calendar</span>
                <span className="legend-value">13</span>
                <span className="legend-percent">10%</span>
              </div>
              <div className={`legend-item ${expandedSection === 'notes' ? 'active' : ''}`} onClick={() => toggleSection('notes')}>
                <span className="legend-color notes"></span>
                <span className="legend-label">Notes</span>
                <span className="legend-value">22</span>
                <span className="legend-percent">7%</span>
              </div>
            </div>
          </div>

          {/* Expandable Dynamic Sections */}
          {expandedSection === 'emails' && (
            <div className="draft-section-detail">
              <div className="section-detail-header">Emails in Scope (temporal decay)</div>
              <div className="decay-rows">
                <div className="decay-row"><span>Last 3 days</span><div className="mini-bar"><div style={{ width: '85%' }}></div></div><span>4</span></div>
                <div className="decay-row"><span>This week</span><div className="mini-bar"><div style={{ width: '55%' }}></div></div><span>8</span></div>
                <div className="decay-row"><span>This month</span><div className="mini-bar"><div style={{ width: '25%' }}></div></div><span>12</span></div>
                <div className="decay-row faded"><span>Older</span><div className="mini-bar"><div style={{ width: '8%' }}></div></div><span>23</span></div>
              </div>
            </div>
          )}

          {expandedSection === 'tasks' && (
            <div className="draft-section-detail">
              <div className="section-detail-header">Tasks in Scope (urgency)</div>
              <div className="decay-rows">
                <div className="decay-row"><span>Overdue</span><div className="mini-bar urgent"><div style={{ width: '90%' }}></div></div><span>2</span></div>
                <div className="decay-row"><span>Due soon</span><div className="mini-bar"><div style={{ width: '75%' }}></div></div><span>3</span></div>
                <div className="decay-row"><span>This week</span><div className="mini-bar"><div style={{ width: '45%' }}></div></div><span>5</span></div>
                <div className="decay-row faded"><span>Later</span><div className="mini-bar"><div style={{ width: '15%' }}></div></div><span>8</span></div>
              </div>
            </div>
          )}

          {expandedSection === 'calendar' && (
            <div className="draft-section-detail">
              <div className="section-detail-header">Calendar Events (proximity)</div>
              <div className="decay-rows">
                <div className="decay-row"><span>Today</span><div className="mini-bar"><div style={{ width: '95%' }}></div></div><span>1</span></div>
                <div className="decay-row"><span>Tomorrow</span><div className="mini-bar"><div style={{ width: '80%' }}></div></div><span>2</span></div>
                <div className="decay-row"><span>This week</span><div className="mini-bar"><div style={{ width: '50%' }}></div></div><span>4</span></div>
                <div className="decay-row faded"><span>Past</span><div className="mini-bar"><div style={{ width: '20%' }}></div></div><span>6</span></div>
              </div>
            </div>
          )}

          {expandedSection === 'notes' && (
            <div className="draft-section-detail">
              <div className="section-detail-header">Related Notes (relevance)</div>
              <div className="decay-rows">
                <div className="decay-row"><span>In scope</span><div className="mini-bar"><div style={{ width: '70%' }}></div></div><span>7</span></div>
                <div className="decay-row"><span>Linked</span><div className="mini-bar"><div style={{ width: '45%' }}></div></div><span>3</span></div>
                <div className="decay-row faded"><span>Keyword match</span><div className="mini-bar"><div style={{ width: '20%' }}></div></div><span>12</span></div>
              </div>
            </div>
          )}

          <button className="draft-generate-btn">
            <i className="bi bi-magic"></i>
            Generate Draft
          </button>
        </div>
      )}
    </div>
  );
};

const MessagesPage = () => {
  const { activeScopeFilter, getScopeColor } = useOutletContext() || {};
  
  const [messages, setMessages] = useState([]);
  const [scopes, setScopes] = useState([]);
  const [selectedMessage, setSelectedMessage] = useState(null);
  const [searchQuery, setSearchQuery] = useState('');
  const [selectedSource, setSelectedSource] = useState(null);
  const [showSourceDropdown, setShowSourceDropdown] = useState(false);

  useEffect(() => {
    loadData();
  }, []);

  const loadData = () => {
    setMessages(messageService.getAll());
    setScopes(scopeService.getAll());
  };

  const handleSelectMessage = (message) => {
    setSelectedMessage(message);
    // Mark as read if unread
    if (message.unread) {
      messageService.update(message.id, { unread: false });
      loadData(); // Refresh to update the unread status
    }
  };

  const getScope = (scopeId) => scopes.find(s => s.id === scopeId);

  // Get unique sources from messages
  const availableSources = useMemo(() => {
    const sourceSet = new Set(messages.map(m => m.source || m.type || 'email'));
    return Array.from(sourceSet).map(s => MESSAGE_SOURCES[s] || { 
      id: s, 
      label: s.charAt(0).toUpperCase() + s.slice(1), 
      icon: 'bi-envelope', 
      color: '#6b7280' 
    });
  }, [messages]);

  // Filter and sort messages
  const filteredMessages = useMemo(() => {
    let filtered = [...messages];

    // Filter by search
    if (searchQuery) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter(m =>
        m.subject?.toLowerCase().includes(query) ||
        m.from?.toLowerCase().includes(query) ||
        m.snippet?.toLowerCase().includes(query)
      );
    }

    // Filter by source
    if (selectedSource) {
      filtered = filtered.filter(m => 
        (m.source || m.type || 'email') === selectedSource
      );
    }

    // Filter by scope
    if (activeScopeFilter) {
      filtered = filtered.filter(m => 
        m.scopeIds && m.scopeIds.includes(activeScopeFilter)
      );
    }

    // Sort by timestamp (newest first)
    filtered.sort((a, b) => new Date(b.timestamp) - new Date(a.timestamp));

    return filtered;
  }, [messages, searchQuery, selectedSource, activeScopeFilter]);

  const formatTimestamp = (timestamp) => {
    const date = new Date(timestamp);
    const now = new Date();
    const diffMs = now - date;
    const diffDays = Math.floor(diffMs / (1000 * 60 * 60 * 24));
    
    if (diffDays === 0) {
      return date.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' });
    }
    if (diffDays === 1) return 'Yesterday';
    if (diffDays < 7) return date.toLocaleDateString('en-US', { weekday: 'short' });
    return date.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  };

  const getSourceInfo = (message) => {
    const sourceId = message.source || message.type || 'email';
    return MESSAGE_SOURCES[sourceId] || { 
      id: sourceId, 
      label: sourceId, 
      icon: 'bi-envelope', 
      color: '#6b7280' 
    };
  };

  // Sources that don't have subject lines (just direct messages)
  const noSubjectSources = ['sms', 'linkedin', 'whatsapp', 'slack'];

  const MessageRow = ({ message }) => {
    const messageScopes = (message.scopeIds || [])
      .map(id => getScope(id))
      .filter(Boolean);
    const source = getSourceInfo(message);
    const sourceId = message.source || message.type || 'email';
    const hasSubject = !noSubjectSources.includes(sourceId) && message.subject;
    
    return (
      <div 
        className={`message-row ${selectedMessage?.id === message.id ? 'selected' : ''} ${message.unread ? 'unread' : ''}`}
        onClick={() => handleSelectMessage(message)}
      >
        <span className={`message-source-badge ${message.unread ? 'unread' : ''}`}>
          <i className={`bi ${message.unread ? source.iconFill : source.icon}`}></i>
        </span>
        <div className="message-content">
          <div className="message-header">
            <span className="message-from">{message.from}</span>
            <span className="message-time">{formatTimestamp(message.timestamp)}</span>
          </div>
          {hasSubject ? (
            <>
              <div className="message-subject">{message.subject}</div>
              <div className="message-snippet">{message.snippet}</div>
            </>
          ) : (
            <div className="message-text">{message.snippet}</div>
          )}
          {messageScopes.length > 0 && (
            <div className="message-scopes">
              {messageScopes.map(scope => {
                const color = getScopeColor ? getScopeColor(scope) : scope.color || '#6366f1';
                return (
                  <span 
                    key={scope.id}
                    className="message-scope-tag"
                    style={{ 
                      background: `color-mix(in srgb, ${color} 15%, transparent)`,
                      color: color 
                    }}
                  >
                    {scope.name}
                  </span>
                );
              })}
            </div>
          )}
        </div>
      </div>
    );
  };

  const MessageDetail = ({ message }) => {
    if (!message) {
      return (
        <div className="message-detail-empty">
          <p>Select a message to read</p>
        </div>
      );
    }

    const messageScopes = (message.scopeIds || [])
      .map(id => getScope(id))
      .filter(Boolean);
    const source = getSourceInfo(message);
    const sourceId = message.source || message.type || 'email';
    const hasSubject = !noSubjectSources.includes(sourceId) && message.subject;

    return (
      <div className="message-detail">
        <div className="message-detail-header">
          <div className="message-detail-from">
            <div className="message-detail-sender">{message.from}</div>
            <div className="message-detail-to">To: {message.to?.join(', ') || 'me'}</div>
          </div>
          <div className="message-detail-meta">
            <span 
              className="message-source-badge"
              style={{ 
                background: `color-mix(in srgb, ${source.color} 12%, white)`,
                color: source.color 
              }}
            >
              <i className={`bi ${source.icon}`}></i>
              {source.label}
            </span>
            <span className="message-detail-time">
              {new Date(message.timestamp).toLocaleString('en-US', {
                weekday: 'short',
                month: 'short',
                day: 'numeric',
                hour: 'numeric',
                minute: '2-digit',
              })}
            </span>
          </div>
        </div>
        
        {hasSubject && (
          <h2 className="message-detail-subject">{message.subject}</h2>
        )}
        
        {messageScopes.length > 0 && (
          <div className="message-detail-scopes">
            {messageScopes.map(scope => {
              const color = getScopeColor ? getScopeColor(scope) : scope.color || '#6366f1';
              return (
                <span 
                  key={scope.id}
                  className="message-scope-tag"
                  style={{ 
                    background: `color-mix(in srgb, ${color} 15%, transparent)`,
                    color: color 
                  }}
                >
                  <span className="scope-dot" style={{ background: color }}></span>
                  {scope.name}
                </span>
              );
            })}
          </div>
        )}
        
        <div className="message-detail-body">
          <p>{message.snippet}</p>
        </div>

        <div className="message-detail-actions">
          <button className="action-badge">
            <i className="bi bi-reply"></i> Reply
          </button>
          {hasSubject && (
            <button className="action-badge">
              <i className="bi bi-forward"></i> Forward
            </button>
          )}
          <button className="action-badge">
            <i className="bi bi-archive"></i> Archive
          </button>
        </div>

        {/* AI Draft Generation Widget */}
        <DraftContextWidget 
          messageScopes={messageScopes}
          getScopeColor={getScopeColor}
        />
      </div>
    );
  };

  const selectedSourceInfo = selectedSource ? 
    (MESSAGE_SOURCES[selectedSource] || { label: selectedSource, icon: 'bi-envelope', color: '#6b7280' }) : 
    null;

  return (
    <div className="messages-page-container">
      <div className="tile messages-tile">
        {/* Tile Header */}
        <div className="tile-header messages-tile-header">
          <div className="messages-tile-title">
            <span className="tile-title">Messages</span>
            <span className="messages-tile-count">{filteredMessages.length}</span>
          </div>

          <div className="messages-tile-actions">
            {/* Search */}
            <div className="messages-search-input">
              <i className="bi bi-search"></i>
              <input
                type="text"
                placeholder="Search..."
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
              />
              {searchQuery && (
                <button className="search-clear" onClick={() => setSearchQuery('')}>
                  <i className="bi bi-x"></i>
                </button>
              )}
            </div>

            {/* Source Filter */}
            {availableSources.length > 0 && (
              <div className="messages-source-dropdown-wrapper">
                <button 
                  className={`action-badge ${selectedSource ? 'has-selection' : ''}`}
                  onClick={() => setShowSourceDropdown(!showSourceDropdown)}
                  style={selectedSourceInfo ? { 
                    background: `color-mix(in srgb, ${selectedSourceInfo.color} 12%, white)`,
                    borderColor: `color-mix(in srgb, ${selectedSourceInfo.color} 30%, #dee2e6)`,
                    color: selectedSourceInfo.color 
                  } : undefined}
                >
                  <i className={`bi ${selectedSourceInfo?.icon || 'bi-funnel'}`}></i>
                  {selectedSourceInfo?.label || 'Source'}
                  {selectedSource ? (
                    <span 
                      className="source-clear-x"
                      onClick={(e) => {
                        e.stopPropagation();
                        setSelectedSource(null);
                      }}
                    >
                      <i className="bi bi-x"></i>
                    </span>
                  ) : (
                    <i className="bi bi-chevron-down"></i>
                  )}
                </button>
                
                {showSourceDropdown && (
                  <>
                    <div 
                      className="messages-source-backdrop" 
                      onClick={() => setShowSourceDropdown(false)} 
                    />
                    <div className="messages-source-dropdown">
                      <div className="source-dropdown-header">
                        <span>Filter by source</span>
                        {selectedSource && (
                          <button onClick={() => setSelectedSource(null)}>
                            Clear
                          </button>
                        )}
                      </div>
                      <div className="source-dropdown-list">
                        {availableSources.map(source => (
                          <button
                            key={source.id}
                            className={`source-dropdown-item ${selectedSource === source.id ? 'active' : ''}`}
                            onClick={() => {
                              setSelectedSource(selectedSource === source.id ? null : source.id);
                              setShowSourceDropdown(false);
                            }}
                          >
                            <i className={`bi ${source.icon}`} style={{ color: source.color }}></i>
                            <span className="source-name">{source.label}</span>
                            {selectedSource === source.id && <i className="bi bi-check"></i>}
                          </button>
                        ))}
                      </div>
                    </div>
                  </>
                )}
              </div>
            )}
          </div>
        </div>

        {/* Tile Body - Messages Layout */}
        <div className="tile-body messages-tile-body">
          {filteredMessages.length === 0 ? (
            <div className="messages-empty">
              <p>No messages</p>
              <span>
                {searchQuery || selectedSource || activeScopeFilter 
                  ? 'Try adjusting your filters' 
                  : 'Your inbox is empty'}
              </span>
            </div>
          ) : (
            <div className="messages-layout">
              {/* Message List */}
              <div className="messages-list">
                {filteredMessages.map(message => (
                  <MessageRow key={message.id} message={message} />
                ))}
              </div>

              {/* Message Detail */}
              <div className="messages-detail-panel">
                <MessageDetail message={selectedMessage} />
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
};

export default MessagesPage;
