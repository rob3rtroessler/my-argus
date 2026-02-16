/**
 * Load Ticket Modal
 * 
 * Modal for browsing and loading JIRA tickets from the DSRC board.
 * Displays ticket list and full JSON details for the selected ticket.
 */
import React, { useState } from 'react';
import { Modal, Button, Spinner, ListGroup, Form } from 'react-bootstrap';
import { useJiraBoardTickets, useJiraTicket, useJiraStatus } from '../api/queries';
import { useCurator } from '../context/CuratorContext';

// DSRC Board ID
const DSRC_BOARD_ID = 1176;

// DSRC Custom Field Mapping (from JIRA XML export)
const DSRC_FIELD_MAP = {
  // Sampling / Data Request Fields
  'customfield_11426': { name: 'Case Count Requested', type: 'number', category: 'sampling' },
  'customfield_11427': { name: 'Coding Quality Requested', type: 'percent', category: 'sampling' },
  'customfield_11523': { name: 'Coding/Grading Required', type: 'select', category: 'sampling' },
  'customfield_11432': { name: 'Sampling Strategy', type: 'textarea', category: 'sampling' },
  
  // Data Filters
  'customfield_11431': { name: 'Data Set Filters', type: 'textarea', category: 'filters' },
  'customfield_11430': { name: 'Data Source Type', type: 'select', category: 'filters' },
  'customfield_11428': { name: 'Request Reason', type: 'select', category: 'filters' },
  'customfield_11490': { name: 'Critical Data Elements', type: 'textarea', category: 'filters' },
  
  // Date Range
  'customfield_11424': { name: 'Date Range Start', type: 'date', category: 'dates' },
  'customfield_11425': { name: 'Date Range End', type: 'date', category: 'dates' },
  'customfield_10265': { name: 'Requested Completion', type: 'date', category: 'dates' },
  
  // Scope
  'customfield_10077': { name: 'Hospital System', type: 'multiselect', category: 'scope' },
  'customfield_10153': { name: 'Service Line', type: 'multiselect', category: 'scope' },
};

export default function LoadTicketModal({ show, onHide, onSelectTicket }) {
  const [selectedTicketKey, setSelectedTicketKey] = useState(null);
  const [selectedDraft, setSelectedDraft] = useState(null);
  const [searchFilter, setSearchFilter] = useState('');
  
  // Get local drafts from context
  const { localDrafts, deleteDraft } = useCurator();
  
  // Check if JIRA is configured
  const { data: jiraStatus, isLoading: statusLoading } = useJiraStatus({
    enabled: show,
  });
  
  // Fetch tickets from DSRC board
  const { 
    data: boardData, 
    isLoading: ticketsLoading, 
    error: ticketsError,
    refetch: refetchTickets,
  } = useJiraBoardTickets(
    { boardId: DSRC_BOARD_ID, maxResults: 100 },
    { enabled: show && jiraStatus?.configured }
  );
  
  // Fetch selected ticket details (full data including description)
  const {
    data: selectedTicket,
    isLoading: ticketLoading,
  } = useJiraTicket(selectedTicketKey, { full: true }, {
    enabled: Boolean(selectedTicketKey) && !selectedDraft,
  });
  
  const tickets = boardData?.tickets || [];
  
  // Filter local drafts by search term
  const filteredDrafts = localDrafts.filter(draft => {
    if (!searchFilter) return true;
    const search = searchFilter.toLowerCase();
    return (
      draft.ticketNumber?.toLowerCase().includes(search) ||
      draft.description?.toLowerCase().includes(search)
    );
  });
  
  // Filter JIRA tickets by search term
  const filteredTickets = tickets.filter(ticket => {
    if (!searchFilter) return true;
    const search = searchFilter.toLowerCase();
    return (
      ticket.ticket_id?.toLowerCase().includes(search) ||
      ticket.summary?.toLowerCase().includes(search) ||
      ticket.assignee?.toLowerCase().includes(search)
    );
  });
  
  const handleSelectTicket = (ticketKey) => {
    setSelectedTicketKey(ticketKey);
    setSelectedDraft(null);
  };
  
  const handleSelectDraft = (draft) => {
    setSelectedDraft(draft);
    setSelectedTicketKey(null);
  };
  
  const handleLoadTicket = () => {
    if (selectedDraft) {
      onSelectTicket?.(selectedDraft);
      onHide();
    } else if (selectedTicket) {
      onSelectTicket?.(selectedTicket);
      onHide();
    }
  };
  
  const handleDeleteDraft = (e, ticketNumber) => {
    e.stopPropagation();
    deleteDraft(ticketNumber);
    if (selectedDraft?.ticketNumber === ticketNumber) {
      setSelectedDraft(null);
    }
  };
  
  const handleClose = () => {
    setSelectedTicketKey(null);
    setSelectedDraft(null);
    setSearchFilter('');
    onHide();
  };
  
  // Format relative time
  const formatRelativeTime = (dateStr) => {
    if (!dateStr) return '';
    const date = new Date(dateStr);
    const now = new Date();
    const diffMs = now - date;
    const diffMins = Math.floor(diffMs / 60000);
    const diffHours = Math.floor(diffMs / 3600000);
    const diffDays = Math.floor(diffMs / 86400000);
    
    if (diffMins < 1) return 'just now';
    if (diffMins < 60) return `${diffMins}m ago`;
    if (diffHours < 24) return `${diffHours}h ago`;
    return `${diffDays}d ago`;
  };
  
  // Status color mapping - only done/complete is green, rest is light grey
  const getStatusColor = (status) => {
    const statusLower = status?.toLowerCase() || '';
    if (statusLower.includes('done') || statusLower.includes('complete')) return '#198754'; // green
    return '#c9cdd1'; // light grey for everything else
  };
  
  return (
    <Modal 
      show={show} 
      onHide={handleClose} 
      size="xl" 
      centered
      contentClassName="border"
      style={{
        '--modal-border-color': 'color-mix(in srgb, var(--cmx-purple) 50%, var(--line))',
      }}
    >
      <style>{`
        .modal-content.border {
          border: 1px solid color-mix(in srgb, var(--cmx-purple) 50%, var(--line)) !important;
          border-radius: var(--radius, 8px);
          overflow: hidden;
        }
      `}</style>
      <Modal.Header 
        closeButton
        style={{
          height: '42px',
          minHeight: '42px',
          padding: '0 12px',
          backgroundColor: 'color-mix(in srgb, var(--cmx-purple) 8%, white)',
          borderBottom: '1px solid var(--line)',
        }}
      >
        <Modal.Title 
          style={{
            fontWeight: 600,
            fontSize: '0.9rem',
            color: 'var(--ink)',
          }}
        >
          Select Ticket
        </Modal.Title>
      </Modal.Header>
      
      <Modal.Body style={{ minHeight: '500px' }}>
        {/* JIRA Not Configured */}
        {statusLoading ? (
          <div className="text-center py-5">
            <Spinner animation="border" style={{ color: 'var(--cmx-purple)' }} />
            <div className="text-muted mt-2">Checking JIRA connection...</div>
          </div>
        ) : !jiraStatus?.configured ? (
          <div className="text-center py-5">
            <i className="bi bi-exclamation-triangle text-warning fs-1"></i>
            <h5 className="mt-3">JIRA Not Configured</h5>
            <p className="text-muted">
              JIRA integration is not configured. Please check your environment variables:
            </p>
            <code className="d-block text-start bg-light p-3 rounded mx-auto" style={{ maxWidth: '400px' }}>
              JIRA_BASE_URL<br />
              JIRA_EMAIL<br />
              JIRA_API_TOKEN
            </code>
          </div>
        ) : (
          <div className="row h-100">
            {/* Left: Ticket List */}
            <div className="col-5 border-end" style={{ maxHeight: '450px', overflowY: 'auto' }}>
              {/* Search */}
              <Form.Control
                type="text"
                placeholder="Search tickets..."
                value={searchFilter}
                onChange={(e) => setSearchFilter(e.target.value)}
                className="mb-3"
                size="sm"
              />
              
              {ticketsLoading ? (
                <div className="text-center py-4">
                  <Spinner animation="border" size="sm" style={{ color: 'var(--cmx-purple)' }} />
                  <div className="text-muted small mt-2">Loading tickets...</div>
                </div>
              ) : ticketsError ? (
                <div className="text-center py-4 text-danger">
                  <i className="bi bi-exclamation-circle fs-4"></i>
                  <div className="small mt-2">{ticketsError.message}</div>
                  <Button 
                    variant="link" 
                    size="sm" 
                    onClick={() => refetchTickets()}
                    style={{ color: 'var(--cmx-purple)' }}
                  >
                    Retry
                  </Button>
                </div>
              ) : filteredTickets.length === 0 && filteredDrafts.length === 0 ? (
                <div className="text-center py-4 text-muted">
                  <i className="bi bi-inbox fs-4"></i>
                  <div className="small mt-2">No tickets found</div>
                </div>
              ) : (
                <ListGroup variant="flush">
                  {/* Local Drafts */}
                  {filteredDrafts.map(draft => {
                    const isSelected = selectedDraft?.ticketNumber === draft.ticketNumber;
                    return (
                      <ListGroup.Item
                        key={`draft-${draft.ticketNumber}`}
                        action
                        onClick={() => handleSelectDraft(draft)}
                        className="py-2 px-2"
                        style={{
                          backgroundColor: isSelected ? 'rgba(254, 110, 78, 0.12)' : 'transparent',
                          borderLeft: isSelected ? '3px solid var(--cmx-coral, #FE6E4E)' : '3px solid transparent',
                        }}
                      >
                        <div className="d-flex justify-content-between align-items-start">
                          <div style={{ flex: 1, minWidth: 0 }}>
                            <div className="fw-semibold small" style={{ color: 'var(--ink)' }}>
                              {draft.ticketNumber}
                            </div>
                            <div 
                              className="text-truncate small text-muted" 
                              style={{ maxWidth: '180px' }}
                              title={draft.description}
                            >
                              {draft.description || 'No description'}
                            </div>
                          </div>
                          <span 
                            className="badge"
                            style={{ 
                              fontSize: '0.6rem',
                              backgroundColor: 'var(--cmx-coral, #FE6E4E)',
                            }}
                          >
                            Local Draft
                          </span>
                        </div>
                      </ListGroup.Item>
                    );
                  })}
                  
                  {/* JIRA Tickets */}
                  {filteredTickets.map(ticket => {
                    const isSelected = selectedTicketKey === ticket.ticket_id;
                    return (
                      <ListGroup.Item
                        key={ticket.ticket_id}
                        action
                        onClick={() => handleSelectTicket(ticket.ticket_id)}
                        className="py-2 px-2"
                        style={{
                          backgroundColor: isSelected ? 'rgba(219, 172, 255, 0.25)' : 'transparent',
                          borderLeft: isSelected ? '3px solid var(--cmx-purple, #973DDA)' : '3px solid transparent',
                        }}
                      >
                        <div className="d-flex justify-content-between align-items-start">
                          <div style={{ flex: 1, minWidth: 0 }}>
                            <div className="fw-semibold small" style={{ color: 'var(--ink)' }}>
                              {ticket.ticket_id}
                            </div>
                            <div 
                              className="text-truncate small text-muted" 
                              style={{ maxWidth: '200px' }}
                              title={ticket.summary}
                            >
                              {ticket.summary}
                            </div>
                          </div>
                          <span 
                            className="badge"
                            style={{ 
                              fontSize: '0.6rem',
                              backgroundColor: getStatusColor(ticket.status),
                            }}
                          >
                            {ticket.status}
                          </span>
                        </div>
                      </ListGroup.Item>
                    );
                  })}
                </ListGroup>
              )}
              
              {/* Total count */}
              {!ticketsLoading && (tickets.length > 0 || localDrafts.length > 0) && (
                <div className="text-muted small text-center mt-2 pt-2 border-top">
                  {filteredDrafts.length > 0 && (
                    <span style={{ color: 'var(--cmx-coral)' }}>
                      {filteredDrafts.length} draft{filteredDrafts.length !== 1 ? 's' : ''}
                    </span>
                  )}
                  {filteredDrafts.length > 0 && filteredTickets.length > 0 && ' · '}
                  {filteredTickets.length > 0 && (
                    <span>{filteredTickets.length} ticket{filteredTickets.length !== 1 ? 's' : ''}</span>
                  )}
                </div>
              )}
            </div>
            
            {/* Right: Ticket Details */}
            <div className="col-7" style={{ maxHeight: '450px', overflowY: 'auto' }}>
              {selectedDraft ? (
                <DraftDetails draft={selectedDraft} />
              ) : !selectedTicketKey ? (
                <div className="text-center py-5 text-muted">
                  <i className="bi bi-arrow-left-circle fs-1" style={{ opacity: 0.25, color: 'var(--cmx-purple)' }}></i>
                  <div className="mt-3">Select a ticket to view details</div>
                </div>
              ) : ticketLoading ? (
                <div className="text-center py-5">
                  <Spinner animation="border" size="sm" style={{ color: 'var(--cmx-purple)' }} />
                  <div className="text-muted small mt-2">Loading ticket...</div>
                </div>
              ) : selectedTicket ? (
                <TicketDetails ticket={selectedTicket} getStatusColor={getStatusColor} />
              ) : null}
            </div>
          </div>
        )}
      </Modal.Body>
      
      <Modal.Footer>
        <Button variant="secondary" onClick={handleClose}>
          Cancel
        </Button>
        {selectedDraft && (
          <Button 
            variant="outline-danger"
            onClick={() => {
              deleteDraft(selectedDraft.ticketNumber);
              setSelectedDraft(null);
            }}
          >
            Delete Draft
          </Button>
        )}
        <Button 
          onClick={handleLoadTicket}
          disabled={!selectedTicket && !selectedDraft}
          style={selectedDraft 
            ? { backgroundColor: 'var(--cmx-coral)', borderColor: 'var(--cmx-coral)' } 
            : { backgroundColor: 'var(--cmx-purple)', borderColor: 'var(--cmx-purple)' }
          }
        >
          {selectedDraft ? 'Continue Draft' : 'Load Ticket'}
        </Button>
      </Modal.Footer>
    </Modal>
  );
}

/**
 * Draft Details Component
 * Shows local draft info
 */
function DraftDetails({ draft }) {
  return (
    <div>
      {/* Header */}
      <div 
        className="d-flex align-items-center gap-2 mb-3 pb-2 border-bottom"
        style={{ borderColor: 'var(--cmx-coral, #FE6E4E)' }}
      >
        <h5 className="m-0">{draft.ticketNumber}</h5>
        <span className="badge" style={{ backgroundColor: 'var(--cmx-coral, #FE6E4E)', fontSize: '0.65rem' }}>
          Local Draft
        </span>
      </div>
      
      {/* Saved time */}
      <div className="small text-muted mb-3">
        Saved {new Date(draft.savedAt).toLocaleString()}
      </div>
      
      {/* Description */}
      <div className="mb-3">
        <div className="fw-semibold small text-muted mb-1">Description</div>
        <div 
          className="p-2 rounded" 
          style={{ backgroundColor: '#fafafa', fontSize: '0.85rem' }}
        >
          {draft.description || <span className="text-muted fst-italic">No description</span>}
        </div>
      </div>
      
      {/* Conditions */}
      <div>
        <div className="fw-semibold small text-muted mb-1">
          Sampling Conditions ({draft.conditions?.length || 0})
        </div>
        {draft.conditions?.length > 0 ? (
          <div className="border rounded" style={{ backgroundColor: '#fafafa' }}>
            {draft.conditions.map((cond, i) => (
              <div 
                key={cond.id || i}
                className="d-flex align-items-center justify-content-between p-2"
                style={{ borderBottom: i < draft.conditions.length - 1 ? '1px solid #eee' : 'none' }}
              >
                <div className="d-flex flex-wrap gap-1">
                  {Object.entries(cond.filters || {}).filter(([_, v]) => v).map(([k, v]) => (
                    <span 
                      key={k}
                      className="badge"
                      style={{ 
                        backgroundColor: '#e9ecef', 
                        color: '#495057',
                        fontSize: '0.6rem',
                      }}
                    >
                      {v}
                    </span>
                  ))}
                </div>
                <span className="text-muted small">{cond.caseCount} cases</span>
              </div>
            ))}
          </div>
        ) : (
          <div className="text-muted small fst-italic">No conditions defined</div>
        )}
      </div>
    </div>
  );
}

/**
 * Ticket Details Component
 * Shows full ticket info including description and all fields
 */
function TicketDetails({ ticket, getStatusColor }) {
  const [activeTab, setActiveTab] = useState('overview');
  
  // Convert ADF (Atlassian Document Format) to plain text
  const getPlainTextDescription = (description) => {
    if (!description) return null;
    if (typeof description === 'string') return description;
    
    // ADF format - extract text content
    if (description.type === 'doc' && description.content) {
      const extractText = (node) => {
        if (typeof node === 'string') return node;
        if (node.text) return node.text;
        if (node.content) return node.content.map(extractText).join('');
        return '';
      };
      return description.content.map(extractText).join('\n\n');
    }
    
    return JSON.stringify(description);
  };
  
  const plainDescription = getPlainTextDescription(ticket.description);
  
  return (
    <div>
      {/* Ticket Header */}
      <div className="mb-3 pb-2 border-bottom">
        <div className="d-flex justify-content-between align-items-start">
          <div>
            <h5 className="mb-1">{ticket.ticket_id}</h5>
            <div className="text-muted">{ticket.summary}</div>
          </div>
          <a 
            href={ticket.url} 
            target="_blank" 
            rel="noopener noreferrer"
            className="btn btn-sm btn-outline-primary"
          >
            <i className="bi bi-box-arrow-up-right me-1"></i>
            JIRA
          </a>
        </div>
      </div>
      
      {/* Tabs */}
      <ul className="nav nav-tabs nav-tabs-sm mb-3">
        <li className="nav-item">
          <button 
            className={`nav-link ${activeTab === 'overview' ? 'active' : ''}`}
            onClick={() => setActiveTab('overview')}
            style={{ fontSize: '0.8rem' }}
          >
            Overview
          </button>
        </li>
        <li className="nav-item">
          <button 
            className={`nav-link ${activeTab === 'dsrc' ? 'active' : ''}`}
            onClick={() => setActiveTab('dsrc')}
            style={{ fontSize: '0.8rem' }}
          >
            <i className="bi bi-clipboard-data me-1"></i>
            DSRC Fields
          </button>
        </li>
        <li className="nav-item">
          <button 
            className={`nav-link ${activeTab === 'description' ? 'active' : ''}`}
            onClick={() => setActiveTab('description')}
            style={{ fontSize: '0.8rem' }}
          >
            Description
          </button>
        </li>
        <li className="nav-item">
          <button 
            className={`nav-link ${activeTab === 'fields' ? 'active' : ''}`}
            onClick={() => setActiveTab('fields')}
            style={{ fontSize: '0.8rem' }}
          >
            All Fields
          </button>
        </li>
        <li className="nav-item">
          <button 
            className={`nav-link ${activeTab === 'json' ? 'active' : ''}`}
            onClick={() => setActiveTab('json')}
            style={{ fontSize: '0.8rem' }}
          >
            JSON
          </button>
        </li>
      </ul>
      
      {/* Tab Content */}
      <div style={{ maxHeight: '280px', overflowY: 'auto' }}>
        {activeTab === 'overview' && (
          <div className="row">
            <div className="col-6 mb-2">
              <div className="small text-muted">Status</div>
              <span className="badge" style={{ backgroundColor: getStatusColor(ticket.status) }}>{ticket.status}</span>
            </div>
            <div className="col-6 mb-2">
              <div className="small text-muted">Priority</div>
              <div>{ticket.priority || '—'}</div>
            </div>
            <div className="col-6 mb-2">
              <div className="small text-muted">Assignee</div>
              <div>{ticket.assignee || 'Unassigned'}</div>
            </div>
            <div className="col-6 mb-2">
              <div className="small text-muted">Updated</div>
              <div className="small">
                {ticket.updated ? new Date(ticket.updated).toLocaleDateString() : '—'}
              </div>
            </div>
            <div className="col-12 mt-2">
              <div className="small text-muted">Description Preview</div>
              <div className="small text-truncate" style={{ maxHeight: '60px', overflow: 'hidden' }}>
                {plainDescription || <span className="text-muted fst-italic">No description</span>}
              </div>
            </div>
          </div>
        )}
        
        {activeTab === 'dsrc' && (
          <DSRCFieldsView fields={ticket.all_fields} />
        )}
        
        {activeTab === 'description' && (
          <div>
            {ticket.description_html ? (
              <div 
                className="small"
                dangerouslySetInnerHTML={{ __html: ticket.description_html }}
                style={{ lineHeight: 1.6 }}
              />
            ) : plainDescription ? (
              <pre className="small mb-0" style={{ whiteSpace: 'pre-wrap', fontFamily: 'inherit' }}>
                {plainDescription}
              </pre>
            ) : (
              <div className="text-muted fst-italic">No description</div>
            )}
          </div>
        )}
        
        {activeTab === 'fields' && (
          <div>
            {ticket.all_fields && ticket.field_names ? (
              <table className="table table-sm small">
                <thead>
                  <tr>
                    <th style={{ width: '40%' }}>Field</th>
                    <th>Value</th>
                  </tr>
                </thead>
                <tbody>
                  {Object.entries(ticket.all_fields)
                    .filter(([key, value]) => value !== null && key !== 'description')
                    .sort(([a], [b]) => {
                      const nameA = ticket.field_names[a] || a;
                      const nameB = ticket.field_names[b] || b;
                      return nameA.localeCompare(nameB);
                    })
                    .map(([key, value]) => (
                      <tr key={key}>
                        <td className="text-muted">
                          {ticket.field_names[key] || key}
                          {key.startsWith('customfield_') && (
                            <span className="badge bg-light text-muted ms-1" style={{ fontSize: '0.6rem' }}>
                              custom
                            </span>
                          )}
                        </td>
                        <td>
                          <FieldValue value={value} />
                        </td>
                      </tr>
                    ))
                  }
                </tbody>
              </table>
            ) : (
              <div className="text-muted fst-italic">
                Field data not available. Try reloading.
              </div>
            )}
          </div>
        )}
        
        {activeTab === 'json' && (
          <div>
            <div className="d-flex justify-content-end mb-2">
              <Button
                variant="link"
                size="sm"
                className="p-0"
                onClick={() => navigator.clipboard.writeText(JSON.stringify(ticket, null, 2))}
              >
                <i className="bi bi-clipboard me-1"></i>
                Copy
              </Button>
            </div>
            <pre 
              className="bg-light p-3 rounded"
              style={{ fontSize: '0.7rem', maxHeight: '240px', overflowY: 'auto' }}
            >
              {JSON.stringify(ticket, null, 2)}
            </pre>
          </div>
        )}
      </div>
    </div>
  );
}

/**
 * Render a field value (handles objects, arrays, etc.)
 */
function FieldValue({ value }) {
  if (value === null || value === undefined) {
    return <span className="text-muted">—</span>;
  }
  
  if (typeof value === 'boolean') {
    return value ? '✓ Yes' : '✗ No';
  }
  
  if (typeof value === 'string' || typeof value === 'number') {
    return <span>{String(value)}</span>;
  }
  
  if (Array.isArray(value)) {
    if (value.length === 0) return <span className="text-muted">—</span>;
    return (
      <span>
        {value.map((item, i) => (
          <span key={i}>
            {i > 0 && ', '}
            {typeof item === 'object' ? (item.name || item.value || JSON.stringify(item)) : item}
          </span>
        ))}
      </span>
    );
  }
  
  if (typeof value === 'object') {
    // Common JIRA object patterns
    if (value.name) return <span>{value.name}</span>;
    if (value.displayName) return <span>{value.displayName}</span>;
    if (value.value) return <span>{value.value}</span>;
    if (value.emailAddress) return <span>{value.emailAddress}</span>;
    
    // Fallback to JSON
    return (
      <code className="small" style={{ fontSize: '0.7rem' }}>
        {JSON.stringify(value)}
      </code>
    );
  }
  
  return <span>{String(value)}</span>;
}

/**
 * DSRC-Specific Fields View
 * Shows the custom fields relevant to Data Sourcing requests in a structured layout
 */
function DSRCFieldsView({ fields }) {
  if (!fields) {
    return <div className="text-muted fst-italic">Field data not available</div>;
  }
  
  // Extract and format DSRC-specific fields
  const getFieldValue = (fieldId) => {
    const value = fields[fieldId];
    if (value === null || value === undefined) return null;
    
    // Handle JIRA's various value formats
    if (typeof value === 'object') {
      if (value.value) return value.value; // select fields
      if (value.name) return value.name;
      if (Array.isArray(value)) {
        return value.map(v => v.value || v.name || v).join(', ');
      }
      // ADF content (rich text)
      if (value.type === 'doc' && value.content) {
        return extractTextFromADF(value);
      }
    }
    return value;
  };
  
  // Extract text from Atlassian Document Format
  const extractTextFromADF = (adf) => {
    if (!adf || !adf.content) return '';
    const extractNode = (node) => {
      if (typeof node === 'string') return node;
      if (node.text) return node.text;
      if (node.content) return node.content.map(extractNode).join('');
      return '';
    };
    return adf.content.map(extractNode).join('\n');
  };
  
  // Format date values
  const formatDate = (value) => {
    if (!value) return '—';
    try {
      return new Date(value).toLocaleDateString();
    } catch {
      return value;
    }
  };
  
  // Group fields by category
  const categories = {
    scope: { title: 'Scope', icon: 'bi-geo-alt', fields: [] },
    sampling: { title: 'Sampling Requirements', icon: 'bi-collection', fields: [] },
    filters: { title: 'Data Filters', icon: 'bi-funnel', fields: [] },
    dates: { title: 'Date Range', icon: 'bi-calendar-range', fields: [] },
  };
  
  // Populate categories
  Object.entries(DSRC_FIELD_MAP).forEach(([fieldId, config]) => {
    const value = getFieldValue(fieldId);
    if (value !== null && value !== undefined && value !== '') {
      categories[config.category].fields.push({
        id: fieldId,
        ...config,
        value,
      });
    }
  });
  
  return (
    <div className="dsrc-fields">
      {Object.entries(categories).map(([key, category]) => (
        category.fields.length > 0 && (
          <div key={key} className="mb-3">
            <div className="small text-muted text-uppercase mb-2" style={{ letterSpacing: '0.5px' }}>
              <i className={`bi ${category.icon} me-1`}></i>
              {category.title}
            </div>
            <div className="bg-light rounded p-2">
              {category.fields.map(field => (
                <div key={field.id} className="d-flex justify-content-between py-1 border-bottom border-white">
                  <span className="text-muted small">{field.name}</span>
                  <span className="small fw-medium">
                    {field.type === 'date' ? formatDate(field.value) :
                     field.type === 'percent' ? `${field.value}%` :
                     field.type === 'number' ? Number(field.value).toLocaleString() :
                     field.value}
                  </span>
                </div>
              ))}
            </div>
          </div>
        )
      ))}
      
      {/* Summary Card */}
      <div className="mt-3 p-3 border rounded bg-white">
        <div className="small text-muted text-uppercase mb-2">
          <i className="bi bi-info-circle me-1"></i>
          Quick Summary
        </div>
        <div className="d-flex flex-wrap gap-2">
          {getFieldValue('customfield_10077') && (
            <Badge bg="primary" className="fw-normal">
              {getFieldValue('customfield_10077')}
            </Badge>
          )}
          {getFieldValue('customfield_10153') && (
            <Badge bg="info" className="fw-normal">
              {getFieldValue('customfield_10153')}
            </Badge>
          )}
          {getFieldValue('customfield_11426') && (
            <Badge bg="secondary" className="fw-normal">
              {Number(getFieldValue('customfield_11426')).toLocaleString()} cases
            </Badge>
          )}
          {getFieldValue('customfield_11427') && (
            <Badge bg="success" className="fw-normal">
              {getFieldValue('customfield_11427')}% quality
            </Badge>
          )}
        </div>
      </div>
    </div>
  );
}

