import React, { useState, useEffect, useMemo, useCallback, memo, useRef } from 'react';
import { useOutletContext, useSearchParams } from 'react-router-dom';
import { Alert, Spinner, Dropdown, Modal, Button, Form } from 'react-bootstrap';
import ReactQuill from 'react-quill';
import 'react-quill/dist/quill.snow.css';
import api from '@/services/api';
import { useSession } from '@/context/SessionContext';

// Quill modules config - Gmail-like toolbar, defined outside component to prevent recreation
const QUILL_MODULES = {
  toolbar: [
    [{ 'font': [] }],
    [{ 'size': ['small', false, 'large', 'huge'] }],
    ['bold', 'italic', 'underline', 'strike'],
    [{ 'color': [] }, { 'background': [] }],
    [{ 'align': [] }],
    [{ 'list': 'ordered' }, { 'list': 'bullet' }],
    [{ 'indent': '-1' }, { 'indent': '+1' }],
    ['link', 'image'],
    ['clean']
  ],
};

/**
 * DraftResponseEditor - Isolated component for editing AI draft responses
 * Extracted to prevent focus loss from parent re-renders
 */
const DraftResponseEditor = memo(({ message, onSuccess, onNotify }) => {
  const [isEditing, setIsEditing] = useState(false);
  const [subject, setSubject] = useState('');
  const [body, setBody] = useState('');
  const [isSending, setIsSending] = useState(false);
  
  const draft = message?.draft_response;
  
  if (!draft) return null;
  
  const handleStartEdit = () => {
    // Convert plain text newlines to HTML paragraphs for Quill
    const bodyText = draft.body || '';
    const htmlBody = bodyText
      .split('\n\n')
      .map(para => `<p>${para.replace(/\n/g, '<br>')}</p>`)
      .join('');
    setSubject(draft.subject || `Re: ${message.subject || ''}`);
    setBody(htmlBody);
    setIsEditing(true);
  };
  
  const handleCancel = () => {
    setIsEditing(false);
    setSubject('');
    setBody('');
  };
  
  const handleSendToGmail = async (useEdited = false) => {
    try {
      setIsSending(true);
      onNotify?.({ type: 'info', message: 'Creating draft in Gmail...' });
      
      let sendBody = useEdited ? body : draft.body;
      let sendSubject = useEdited ? subject : draft.subject;
      
      // Strip HTML tags for plain text email if edited
      if (useEdited) {
        sendBody = sendBody.replace(/<[^>]*>/g, '').trim();
      }
      
      const resp = await api.post(`/messages/${message.message_id}/create-gmail-draft`, {
        subject: sendSubject,
        body: sendBody,
      });
      
      if (resp.data.gmail_url) {
        window.open(resp.data.gmail_url, '_blank');
        onNotify?.({ type: 'success', message: 'Draft created! Opening Gmail...' });
        if (useEdited) {
          setIsEditing(false);
        }
        onSuccess?.();
      }
    } catch (err) {
      console.error('Failed to create Gmail draft:', err);
      onNotify?.({ 
        type: 'error', 
        message: err.response?.data?.detail || 'Failed to create Gmail draft' 
      });
    } finally {
      setIsSending(false);
    }
  };
  
  const handleCopy = () => {
    navigator.clipboard.writeText(draft.body || '');
    onNotify?.({ type: 'success', message: 'Draft copied to clipboard!' });
  };
  
  return (
    <div className="message-draft-response-section">
      <div className="draft-response-header">
        <div className="draft-response-title">
          <i className="bi bi-stars"></i>
          <span>AI Suggested Response</span>
          {draft.tone && !isEditing && (
            <span className="draft-tone-pill">{draft.tone}</span>
          )}
        </div>
        <div className="draft-response-actions">
          {!isEditing ? (
            <>
              <button 
                className="draft-action-btn"
                onClick={handleStartEdit}
                title="Edit draft before sending"
              >
                <i className="bi bi-pencil"></i>
                Edit
              </button>
              <button 
                className="draft-action-btn"
                onClick={handleCopy}
                title="Copy draft to clipboard"
              >
                <i className="bi bi-clipboard"></i>
                Copy
              </button>
              <button 
                className="draft-action-btn primary"
                onClick={() => handleSendToGmail(false)}
                disabled={isSending}
                title="Create draft in Gmail and open it"
              >
                <i className="bi bi-send"></i>
                {isSending ? 'Sending...' : 'Use in Gmail'}
              </button>
            </>
          ) : (
            <>
              <button 
                className="draft-action-btn"
                onClick={handleCancel}
                title="Cancel editing"
              >
                <i className="bi bi-x-lg"></i>
                Cancel
              </button>
              <button 
                className="draft-action-btn primary"
                onClick={() => handleSendToGmail(true)}
                disabled={isSending}
                title="Send edited draft to Gmail"
              >
                <i className="bi bi-send"></i>
                {isSending ? 'Sending...' : 'Send to Gmail'}
              </button>
            </>
          )}
        </div>
      </div>
      
      {/* Subject */}
      {isEditing ? (
        <div className="draft-edit-field">
          <label>Subject:</label>
          <input
            type="text"
            value={subject}
            onChange={(e) => setSubject(e.target.value)}
            placeholder="Email subject..."
          />
        </div>
      ) : draft.subject && (
        <div className="draft-response-subject">
          <strong>Subject:</strong> {draft.subject}
        </div>
      )}
      
      {/* Body */}
      {isEditing ? (
        <div className="draft-edit-field draft-editor-wrapper">
          <ReactQuill
            theme="snow"
            value={body}
            onChange={setBody}
            placeholder="Write your response..."
            modules={QUILL_MODULES}
            preserveWhitespace
          />
        </div>
      ) : (
        <div className="draft-response-body">
          {draft.body?.split('\n').map((line, i) => (
            <React.Fragment key={i}>
              {line}
              {i < draft.body.split('\n').length - 1 && <br />}
            </React.Fragment>
          ))}
        </div>
      )}
      
      {!isEditing && (
        <div className="draft-response-meta">
          <span className="draft-meta-item">
            <i className="bi bi-robot"></i>
            Generated by Argus AI
          </span>
          {message.draft_response_created_at && (
            <span className="draft-meta-item">
              <i className="bi bi-clock"></i>
              {new Date(message.draft_response_created_at).toLocaleString()}
            </span>
          )}
        </div>
      )}
    </div>
  );
});

DraftResponseEditor.displayName = 'DraftResponseEditor';

/**
 * MessagesPage
 * 
 * Unified inbox for synced Gmail messages from connected accounts.
 * Supports syncing with date ranges, filtering, viewing, and deleting emails.
 */

const MessagesPage = () => {
  const { activeScopeFilter, setActiveScopeFilter, getScopeColor, spheres = [], scopes = [], refreshCounts } = useOutletContext() || {};
  const { trackChange } = useSession();
  const [searchParams, setSearchParams] = useSearchParams();
  
  // Data state
  const [messages, setMessages] = useState([]);
  const [stats, setStats] = useState({ total: 0, unread: 0 });
  const [accounts, setAccounts] = useState([]);
  
  // UI state
  const [selectedMessage, setSelectedMessage] = useState(null);
  const [threadMessages, setThreadMessages] = useState([]); // All messages in current thread
  const [searchQuery, setSearchQuery] = useState('');
  const [selectedAccount, setSelectedAccount] = useState(null);
  const [filter, setFilter] = useState('all'); // all, unread
  const [mailbox, setMailbox] = useState('inbox'); // inbox, sent, all
  
  // Multi-select state
  const [selectedMessageIds, setSelectedMessageIds] = useState(new Set());
  const [bulkClassifyModalOpen, setBulkClassifyModalOpen] = useState(false);
  const [bulkDeleting, setBulkDeleting] = useState(false);
  const [bulkClassifying, setBulkClassifying] = useState(false);
  
  // Loading state
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [syncing, setSyncing] = useState(false);
  const [syncingAccount, setSyncingAccount] = useState(null);
  const [error, setError] = useState(null);
  const [syncResult, setSyncResult] = useState(null);
  
  // Pagination
  const [offset, setOffset] = useState(0);
  const [hasMore, setHasMore] = useState(true);
  const [totalMessages, setTotalMessages] = useState(0);
  const PAGE_SIZE = 100;
  const messagesListRef = useRef(null);
  
  // Sync modal
  const [showSyncModal, setShowSyncModal] = useState(false);
  
  // Raw email modal
  const [showRawModal, setShowRawModal] = useState(false);
  const [rawEmailData, setRawEmailData] = useState(null);
  const [syncOptions, setSyncOptions] = useState({
    afterDate: '2025-01-01',
    maxResults: 500,
    accountId: null, // null = all accounts
  });
  
  // Classification
  const [showClassifyModal, setShowClassifyModal] = useState(false);
  const [classifyingMessage, setClassifyingMessage] = useState(null);
  const [classifyForm, setClassifyForm] = useState({ scope_id: '', sphere_id: '', reason: '' });
  const [classifying, setClassifying] = useState(false);
  const [showHistoryModal, setShowHistoryModal] = useState(false);
  const [messageHistory, setMessageHistory] = useState([]);
  
  // Rules
  const [showRulesModal, setShowRulesModal] = useState(false);
  const [rules, setRules] = useState([]);
  const [loadingRules, setLoadingRules] = useState(false);
  const [showRuleEditor, setShowRuleEditor] = useState(false);
  const [editingRule, setEditingRule] = useState(null);
  const [ruleForm, setRuleForm] = useState({
    name: '',
    matchFromEmail: '',
    matchFromDomain: '',
    matchSubjectContains: '',
    assignScopeId: '',
    assignSphereId: '',
    priority: 100,
  });
  const [savingRule, setSavingRule] = useState(false);
  const [applyingRules, setApplyingRules] = useState(false);
  
  // Build scopes_by_sphere lookup from context data
  const scopesBySphere = useMemo(() => {
    const lookup = {};
    scopes.forEach(scope => {
      const sphereId = scope.sphereId;
      if (!lookup[sphereId]) lookup[sphereId] = [];
      lookup[sphereId].push(scope);
    });
    return lookup;
  }, [scopes]);

  // Load data on mount and when filter/mailbox changes
  useEffect(() => {
    loadData();
  }, [activeScopeFilter, mailbox]);

  // Handle messageId query parameter - auto-select message when navigating from Decisions page
  useEffect(() => {
    const messageId = searchParams.get('messageId');
    if (messageId && messages.length > 0 && !loading) {
      const message = messages.find(m => m.message_id === messageId);
      if (message) {
        setSelectedMessage(message);
        // Clear the query param after selecting
        setSearchParams({}, { replace: true });
        // Scroll to the message if needed
        setTimeout(() => {
          const element = document.querySelector(`[data-message-id="${messageId}"]`);
          if (element) {
            element.scrollIntoView({ behavior: 'smooth', block: 'center' });
            element.classList.add('highlight-pulse');
            setTimeout(() => element.classList.remove('highlight-pulse'), 2000);
          }
        }, 100);
      } else {
        // Message not in current list - might need to fetch it or clear filter
        console.log('[MessagesPage] Message not found in current list:', messageId);
        // Try fetching without filter
        if (activeScopeFilter) {
          setActiveScopeFilter(null);
        }
      }
    }
  }, [searchParams, messages, loading]);

  const loadData = async (reset = true) => {
    if (reset) {
      setLoading(true);
      setOffset(0);
      setMessages([]);
    }
    setError(null);
    
    try {
      // Build params based on active filter
      const params = { 
        limit: PAGE_SIZE, 
        offset: reset ? 0 : offset,
        mailbox: mailbox, // inbox, sent, or all
      };
      if (activeScopeFilter) {
        params.scope_id = activeScopeFilter;
      }
      
      const [messagesRes, statsRes, accountsRes] = await Promise.all([
        api.get('/messages', { params }),
        api.get('/messages/stats'),
        api.get('/accounts'),
      ]);
      
      const newMessages = messagesRes.messages || [];
      setMessages(reset ? newMessages : [...messages, ...newMessages]);
      setTotalMessages(messagesRes.total || 0);
      setHasMore(newMessages.length === PAGE_SIZE);
      setStats(statsRes);
      setAccounts(accountsRes.accounts || []);
    } catch (err) {
      console.error('Failed to load messages:', err);
      setError(err.message || 'Failed to load messages');
    } finally {
      setLoading(false);
    }
  };
  
  const loadMoreMessages = useCallback(async () => {
    if (loadingMore || !hasMore) return;
    
    setLoadingMore(true);
    const newOffset = offset + PAGE_SIZE;
    
    try {
      const params = { 
        limit: PAGE_SIZE, 
        offset: newOffset,
        mailbox: mailbox,
      };
      if (activeScopeFilter) {
        params.scope_id = activeScopeFilter;
      }
      
      const messagesRes = await api.get('/messages', { params });
      const newMessages = messagesRes.messages || [];
      
      setMessages(prev => [...prev, ...newMessages]);
      setOffset(newOffset);
      setHasMore(newMessages.length === PAGE_SIZE);
    } catch (err) {
      console.error('Failed to load more messages:', err);
    } finally {
      setLoadingMore(false);
    }
  }, [loadingMore, hasMore, offset, activeScopeFilter, mailbox]);

  // Infinite scroll handler
  const handleScroll = useCallback((e) => {
    const { scrollTop, scrollHeight, clientHeight } = e.target;
    // Load more when within 200px of bottom
    if (scrollHeight - scrollTop - clientHeight < 200 && hasMore && !loadingMore) {
      loadMoreMessages();
    }
  }, [hasMore, loadingMore, loadMoreMessages]);

  const handleQuickSync = async (accountId = null) => {
    setSyncing(true);
    setSyncingAccount(accountId);
    setSyncResult(null);
    setError(null);
    
    try {
      let result;
      if (accountId) {
        // Incremental sync - will auto-use last_gmail_sync_at, no max needed for new emails
        result = await api.post(`/accounts/${accountId}/sync`, null, {
          params: { max_results: 500, incremental: true }
        });
        setSyncResult({
          type: 'success',
          message: `${result.stats?.new || 0} new emails from ${result.email}`,
        });
      } else {
        // Incremental sync for all accounts
        result = await api.post('/accounts/sync-all', null, {
          params: { max_results: 500, incremental: true }
        });
        setSyncResult({
          type: 'success',
          message: `${result.summary?.total_new || 0} new emails from ${result.summary?.accounts_synced || 0} accounts`,
        });
      }
      await loadData();
    } catch (err) {
      console.error('Sync failed:', err);
      setError(err.message || 'Sync failed');
    } finally {
      setSyncing(false);
      setSyncingAccount(null);
    }
  };

  const handleFullSync = async () => {
    setShowSyncModal(false);
    setSyncing(true);
    setSyncResult(null);
    setError(null);
    
    try {
      const params = {
        max_results: syncOptions.maxResults,
        after_date: syncOptions.afterDate,
      };
      
      let result;
      if (syncOptions.accountId) {
        result = await api.post(`/accounts/${syncOptions.accountId}/sync`, null, { params });
        setSyncResult({
          type: 'success',
          message: `Full sync complete: ${result.stats?.fetched || 0} emails (${result.stats?.new || 0} new) from ${result.email}`,
        });
      } else {
        result = await api.post('/accounts/sync-all', null, { params });
        setSyncResult({
          type: 'success',
          message: `Full sync complete: ${result.summary?.total_fetched || 0} emails (${result.summary?.total_new || 0} new) from ${result.summary?.accounts_synced || 0} accounts`,
        });
      }
      await loadData();
    } catch (err) {
      console.error('Full sync failed:', err);
      setError(err.message || 'Sync failed');
    } finally {
      setSyncing(false);
    }
  };

  const handleSelectMessage = async (message) => {
    // Fetch the full thread for this message
    try {
      const threadData = await api.get(`/messages/${message.message_id}/thread`);
      
      // === DEBUG: Thread Analysis ===
      console.log('=== THREAD DEBUG ===');
      console.log('Thread ID:', threadData.thread_id);
      console.log('Total messages in thread:', threadData.count);
      console.table(threadData.messages?.map((m, i) => ({
        '#': i + 1,
        'from': m.from_email,
        'to': Array.isArray(m.to_emails) ? m.to_emails[0] : m.to_emails,
        'is_sent': m.gmail_is_sent,
        'date': m.gmail_internal_date?.substring(0, 16),
        'subject': m.subject?.substring(0, 30)
      })));
      console.log('===================');
      
      setThreadMessages(threadData.messages || []);
      
      // Set selected message to the one clicked (for highlighting in list)
      // But also update it with full data from thread
      const fullMessage = threadData.messages?.find(m => m.message_id === message.message_id) || message;
      setSelectedMessage(fullMessage);
    } catch (err) {
      console.error('Failed to load thread:', err);
      // Fallback to single message
      try {
        const fullMessage = await api.get(`/messages/${message.message_id}`);
        setSelectedMessage({ ...message, ...fullMessage });
        setThreadMessages([{ ...message, ...fullMessage }]);
      } catch (e) {
        setSelectedMessage(message);
        setThreadMessages([message]);
      }
    }
    
    // Mark as read if unread
    if (!message.is_read) {
      try {
        await api.patch(`/messages/${message.message_id}`, { is_read: true });
        setMessages(prev => prev.map(m => 
          m.message_id === message.message_id ? { ...m, is_read: true } : m
        ));
        setStats(prev => ({ ...prev, unread: Math.max(0, prev.unread - 1) }));
      } catch (err) {
        console.error('Failed to mark as read:', err);
      }
    }
  };

  const handleDeleteMessage = async (message) => {
    if (!confirm('Delete this message from Argus? (This does not delete from Gmail)')) return;
    
    try {
      await api.delete(`/messages/${message.message_id}`);
      setMessages(prev => prev.filter(m => m.message_id !== message.message_id));
      if (selectedMessage?.message_id === message.message_id) {
        setSelectedMessage(null);
      }
      setSyncResult({ type: 'success', message: 'Message deleted' });
    } catch (err) {
      console.error('Failed to delete message:', err);
      setError(err.message || 'Failed to delete message');
    }
  };

  const handleDeleteAllMessages = async () => {
    const accountName = selectedAccount 
      ? accounts.find(a => a.account_id === selectedAccount)?.email 
      : 'all accounts';
    
    if (!confirm(`Delete all messages from ${accountName}? This cannot be undone.`)) return;
    
    try {
      await api.delete('/messages', { params: selectedAccount ? { account_id: selectedAccount } : {} });
      setMessages([]);
      setSelectedMessage(null);
      await loadData();
      setSyncResult({ type: 'success', message: 'All messages deleted' });
    } catch (err) {
      console.error('Failed to delete messages:', err);
      setError(err.message || 'Failed to delete messages');
    }
  };

  // Classification handlers
  const openClassifyModal = (message) => {
    setClassifyingMessage(message);
    setClassifyForm({
      scope_id: message.scope_id || '',
      sphere_id: message.sphere_id || '',
      reason: '',
    });
    setShowClassifyModal(true);
  };

  const handleClassify = async () => {
    if (!classifyingMessage) return;
    if (!classifyForm.scope_id && !classifyForm.sphere_id) {
      setError('Please select a scope or sphere');
      return;
    }
    
    setClassifying(true);
    try {
      const result = await api.post(`/messages/${classifyingMessage.message_id}/classify`, {
        scope_id: classifyForm.scope_id || null,
        sphere_id: classifyForm.sphere_id || null,
        reason: classifyForm.reason || null,
      });
      
      // Track the change in session context - marks the scope as "touched"
      if (result.changed && classifyForm.scope_id) {
        trackChange({
          entityType: 'message',
          entityId: classifyingMessage.message_id,
          action: 'update',
          before: {
            scopeId: classifyingMessage.scope_id,
            sphereId: classifyingMessage.sphere_id,
          },
          after: {
            scopeId: result.new_scope_id,
            sphereId: result.new_sphere_id,
            subject: classifyingMessage.subject,
          },
          scopeId: classifyForm.scope_id,
        });
      }
      
      // Update message in local state
      setMessages(prev => prev.map(m => 
        m.message_id === classifyingMessage.message_id 
          ? { ...m, scope_id: result.new_scope_id, sphere_id: result.new_sphere_id, classification_source: 'user' }
          : m
      ));
      
      if (selectedMessage?.message_id === classifyingMessage.message_id) {
        setSelectedMessage(prev => ({ 
          ...prev, 
          scope_id: result.new_scope_id, 
          sphere_id: result.new_sphere_id,
          classification_source: 'user'
        }));
      }
      
      setShowClassifyModal(false);
      setSyncResult({ 
        type: 'success', 
        message: result.changed 
          ? `Classified: ${result.changes?.join(', ')}` 
          : 'No changes made'
      });
      
      // Refresh sidebar counts
      if (refreshCounts) refreshCounts();
    } catch (err) {
      console.error('Failed to classify message:', err);
      setError(err.message || 'Failed to classify message');
    } finally {
      setClassifying(false);
    }
  };

  const handleViewHistory = async (message) => {
    try {
      const result = await api.get(`/messages/${message.message_id}/history`);
      setMessageHistory(result.history || []);
      setShowHistoryModal(true);
    } catch (err) {
      console.error('Failed to load history:', err);
      setError(err.message || 'Failed to load history');
    }
  };

  // ==================== RULES HANDLERS ====================
  
  const loadRules = async () => {
    setLoadingRules(true);
    try {
      const result = await api.get('/rules');
      setRules(Array.isArray(result) ? result : []);
    } catch (err) {
      console.error('Failed to load rules:', err);
      setRules([]);
    } finally {
      setLoadingRules(false);
    }
  };

  const openRulesModal = () => {
    loadRules();
    setShowRulesModal(true);
  };

  const openRuleEditor = (rule = null) => {
    if (rule) {
      setEditingRule(rule);
      setRuleForm({
        name: rule.name || '',
        matchFromEmail: rule.matchFromEmail || '',
        matchFromDomain: rule.matchFromDomain || '',
        matchSubjectContains: rule.matchSubjectContains || '',
        assignScopeId: rule.assignScopeId || '',
        assignSphereId: rule.assignSphereId || '',
        priority: rule.priority || 100,
      });
    } else {
      setEditingRule(null);
      setRuleForm({
        name: '',
        matchFromEmail: '',
        matchFromDomain: '',
        matchSubjectContains: '',
        assignScopeId: '',
        assignSphereId: '',
        priority: 100,
      });
    }
    setShowRuleEditor(true);
  };

  const handleSaveRule = async () => {
    if (!ruleForm.name || !ruleForm.assignScopeId) return;
    
    setSavingRule(true);
    try {
      // Backend expects snake_case field names
      const payload = {
        name: ruleForm.name,
        match_from_email: ruleForm.matchFromEmail || null,
        match_from_domain: ruleForm.matchFromDomain || null,
        match_subject_contains: ruleForm.matchSubjectContains || null,
        assign_scope_id: ruleForm.assignScopeId,
        assign_sphere_id: ruleForm.assignSphereId || null,
        priority: ruleForm.priority,
      };
      
      if (editingRule) {
        await api.patch(`/rules/${editingRule.id}`, payload);
      } else {
        await api.post('/rules', payload);
      }
      
      setShowRuleEditor(false);
      loadRules();
    } catch (err) {
      console.error('Failed to save rule:', err);
      const errorMsg = typeof err === 'string' ? err : (err?.message || err?.detail || 'Failed to save rule');
      setError(errorMsg);
    } finally {
      setSavingRule(false);
    }
  };

  const handleDeleteRule = async (ruleId) => {
    if (!window.confirm('Delete this rule?')) return;
    
    try {
      await api.delete(`/rules/${ruleId}`);
      loadRules();
    } catch (err) {
      console.error('Failed to delete rule:', err);
    }
  };

  const handleApplyRules = async () => {
    setApplyingRules(true);
    try {
      const result = await api.post('/rules/apply?apply_to_unclassified_only=true');
      setSyncResult(`Applied rules: ${result.applied} messages classified`);
      loadData(); // Refresh messages
      if (refreshCounts) refreshCounts(); // Refresh sidebar counts
      setTimeout(() => setSyncResult(null), 3000);
    } catch (err) {
      console.error('Failed to apply rules:', err);
      const errorMsg = typeof err === 'string' ? err : (err?.message || err?.detail || 'Failed to apply rules');
      setError(errorMsg);
    } finally {
      setApplyingRules(false);
    }
  };

  const createRuleFromMessage = (message) => {
    setRuleForm({
      name: `From ${message.from_email?.split('@')[1] || 'sender'}`,
      matchFromEmail: message.from_email || '',
      matchFromDomain: '',
      matchSubjectContains: '',
      assignScopeId: '',
      assignSphereId: '',
      priority: 100,
    });
    setEditingRule(null);
    setShowRuleEditor(true);
    setShowRulesModal(true);
  };

  // =====================
  // Multi-select handlers
  // =====================
  
  // Track last clicked index for shift-select
  const lastSelectedIndexRef = useRef(null);
  
  const toggleMessageSelection = (messageId, event) => {
    event?.stopPropagation();
    
    const currentIndex = filteredMessages.findIndex(m => m.message_id === messageId);
    
    // Shift+click: select range
    if (event?.shiftKey && lastSelectedIndexRef.current !== null && currentIndex !== -1) {
      const start = Math.min(lastSelectedIndexRef.current, currentIndex);
      const end = Math.max(lastSelectedIndexRef.current, currentIndex);
      
      setSelectedMessageIds(prev => {
        const next = new Set(prev);
        for (let i = start; i <= end; i++) {
          next.add(filteredMessages[i].message_id);
        }
        return next;
      });
    } else {
      // Normal click: toggle single
      setSelectedMessageIds(prev => {
        const next = new Set(prev);
        if (next.has(messageId)) {
          next.delete(messageId);
        } else {
          next.add(messageId);
        }
        return next;
      });
    }
    
    // Remember this index for next shift-click
    lastSelectedIndexRef.current = currentIndex;
  };

  const selectAllMessages = () => {
    const allIds = filteredMessages.map(m => m.message_id);
    setSelectedMessageIds(new Set(allIds));
  };

  const clearSelection = () => {
    setSelectedMessageIds(new Set());
    lastSelectedIndexRef.current = null;
  };

  const handleBulkDelete = async () => {
    if (selectedMessageIds.size === 0) return;
    
    const confirmed = window.confirm(`Delete ${selectedMessageIds.size} message(s)? This action cannot be undone.`);
    if (!confirmed) return;
    
    setBulkDeleting(true);
    try {
      // Delete each selected message
      const deletePromises = Array.from(selectedMessageIds).map(id => 
        api.delete(`/messages/${id}`)
      );
      await Promise.all(deletePromises);
      
      setSyncResult({ type: 'success', message: `Deleted ${selectedMessageIds.size} messages` });
      clearSelection();
      await loadData();
    } catch (err) {
      console.error('Bulk delete failed:', err);
      setError(err.message || 'Failed to delete messages');
    } finally {
      setBulkDeleting(false);
    }
  };

  const handleBulkClassify = async () => {
    if (selectedMessageIds.size === 0) return;
    
    // Open the classify modal with bulk mode
    setClassifyForm({ scope_id: '', sphere_id: '', reason: '' });
    setBulkClassifyModalOpen(true);
  };

  const submitBulkClassify = async () => {
    if (!classifyForm.scope_id) {
      setError('Please select a scope');
      return;
    }
    
    setBulkClassifying(true);
    try {
      // Classify each selected message
      const classifyPromises = Array.from(selectedMessageIds).map(id => 
        api.post(`/messages/${id}/classify`, {
          scope_id: classifyForm.scope_id,
          sphere_id: classifyForm.sphere_id || null,
          reason: classifyForm.reason || `Bulk classified ${selectedMessageIds.size} messages`,
        })
      );
      await Promise.all(classifyPromises);
      
      setSyncResult({ type: 'success', message: `Classified ${selectedMessageIds.size} messages` });
      setBulkClassifyModalOpen(false);
      clearSelection();
      await loadData();
      if (refreshCounts) refreshCounts();
    } catch (err) {
      console.error('Bulk classify failed:', err);
      setError(err.message || 'Failed to classify messages');
    } finally {
      setBulkClassifying(false);
    }
  };

  // Helper to get scope/sphere display info from context
  const getScopeInfo = (scopeId) => {
    const scope = scopes.find(s => s.id === scopeId);
    if (scope) {
      return { 
        name: scope.name, 
        full_name: scope.fullName || scope.name,
        color: scope.color || getScopeColor?.(scopeId) || '#6b7280',
        icon: scope.icon 
      };
    }
    return { name: scopeId, color: '#6b7280' };
  };

  const getSphereInfo = (sphereId) => {
    const sphere = spheres.find(s => s.id === sphereId);
    if (sphere) {
      return { 
        name: sphere.name, 
        color: sphere.color || '#6b7280',
        icon: sphere.icon 
      };
    }
    return { name: sphereId, color: '#6b7280' };
  };

  // Filter and sort messages (mailbox filter is now server-side)
  const filteredMessages = useMemo(() => {
    let filtered = [...messages];

    // Client-side search filter (for quick filtering without API call)
    if (searchQuery) {
      const query = searchQuery.toLowerCase();
      filtered = filtered.filter(m =>
        m.subject?.toLowerCase().includes(query) ||
        m.from_email?.toLowerCase().includes(query) ||
        m.from_name?.toLowerCase().includes(query) ||
        m.snippet?.toLowerCase().includes(query)
      );
    }

    if (selectedAccount) {
      filtered = filtered.filter(m => m.connected_account_id === selectedAccount);
    }

    if (filter === 'unread') {
      filtered = filtered.filter(m => !m.is_read);
    }

    return filtered;
  }, [messages, searchQuery, selectedAccount, filter, mailbox]);

  const formatTimestamp = (timestamp) => {
    if (!timestamp) return '';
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

  const MessageRow = ({ message }) => {
    const isUnclassified = message.scope_id === '_unclassified';
    const scopeInfo = !isUnclassified ? getScopeInfo(message.scope_id) : null;
    const scopeColor = scopeInfo?.color || '#6b7280';
    const isSelected = selectedMessage?.message_id === message.message_id;
    const isChecked = selectedMessageIds.has(message.message_id);
    const isUnread = !message.is_read;
    const hasPriority = message.priority && message.priority !== 'normal';
    const isSent = message.gmail_is_sent;
    
    // Get recipient display - prefer name, fallback to email username
    const getRecipientName = () => {
      if (message.to_names && Array.isArray(message.to_names) && message.to_names[0]) {
        return message.to_names[0];
      }
      if (message.to_emails && Array.isArray(message.to_emails) && message.to_emails[0]) {
        return message.to_emails[0].split('@')[0];
      }
      return 'Unknown';
    };
    
    return (
      <div 
        className={`message-row ${isSelected ? 'selected' : ''} ${isUnread ? 'unread' : ''} ${isSent ? 'sent' : ''} ${isChecked ? 'checked' : ''}`}
        data-message-id={message.message_id}
        onClick={() => handleSelectMessage(message)}
      >
        {/* Checkbox for multi-select */}
        <div className="message-checkbox" onClick={(e) => toggleMessageSelection(message.message_id, e)}>
          <input 
            type="checkbox" 
            checked={isChecked}
            onChange={() => {}}
          />
        </div>
        
        {/* Unread indicator */}
        <div className="message-unread-indicator">
          {isUnread && <span className="unread-dot"></span>}
        </div>
        
        {/* Main content */}
        <div className="message-content">
          {/* Row 1: Sender/Recipient + Time + Priority */}
          <div className="message-row-1">
            <span className={`message-sender ${isUnread ? 'unread' : ''}`}>
              {isSent ? (
                <>To: {getRecipientName()}</>
              ) : (
                message.from_name || message.from_email?.split('@')[0] || 'Unknown'
              )}
            </span>
            {hasPriority && (
              <span className={`message-priority-indicator ${message.priority}`} title={message.priority}>
                <i className={`bi ${
                  message.priority === 'urgent' ? 'bi-exclamation-circle-fill' :
                  message.priority === 'high' ? 'bi-arrow-up-circle-fill' : 'bi-arrow-down-circle'
                }`}></i>
              </span>
            )}
            <span className="message-time">{formatTimestamp(message.gmail_internal_date)}</span>
          </div>
          
          {/* Row 2: Subject + Scope indicator */}
          <div className="message-row-2">
            <span className={`message-subject ${isUnread ? 'unread' : ''}`}>
              {message.subject || '(no subject)'}
            </span>
            {!isUnclassified && scopeInfo && (
              <span 
                className="message-scope-dot" 
                style={{ backgroundColor: scopeColor }}
                title={scopeInfo.name}
              />
            )}
            {isUnclassified && (
              <span className="message-scope-dot unclassified" title="Needs classification" />
            )}
          </div>
          
          {/* Row 3: Account (if multiple) */}
          {accounts.length > 1 && message.account_email && (
            <div className="message-row-3">
              <span className="message-account-tag">
                {message.account_email.split('@')[0]}
              </span>
            </div>
          )}
        </div>
      </div>
    );
  };

  // Helper to strip quoted email headers and forwarded content from body
  const cleanEmailBody = (html) => {
    if (!html) return html;
    
    // Remove Gmail's quote wrappers entirely
    let cleaned = html
      .replace(/<div class="gmail_quote">[\s\S]*$/gi, '')
      .replace(/<blockquote[^>]*class="[^"]*gmail_quote[^"]*"[^>]*>[\s\S]*$/gi, '')
      .replace(/<div class="gmail_attr">[\s\S]*?<\/div>/gi, '');
    
    // Remove Outlook-style quoted headers block
    cleaned = cleaned
      .replace(/<div[^>]*>[\s\S]*?<b>From:<\/b>[\s\S]*?<\/div>/gi, '')
      .replace(/<p[^>]*class="[^"]*MsoNormal[^"]*"[^>]*>[\s\S]*?<b>From:<\/b>[\s\S]*?<\/p>/gi, '');
    
    // Remove common header line patterns (plain text style)
    cleaned = cleaned
      .replace(/_{10,}[\s\S]*$/gi, '')  // Outlook separator line
      .replace(/-{10,}[\s\S]*?Original Message[\s\S]*$/gi, '')
      .replace(/From:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/Sent:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/To:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/Cc:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/Subject:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/Date:.*?(?:<br|<\/p|<\/div|\n)/gi, '')
      .replace(/On\s+\w+,\s+\w+\s+\d+,\s+\d+.*?wrote:/gi, '');
    
    // Clean up excessive whitespace
    cleaned = cleaned
      .replace(/(<br\s*\/?>\s*){3,}/gi, '<br><br>')
      .replace(/(<p>\s*<\/p>\s*){2,}/gi, '<p></p>');
    
    return cleaned;
  };

  const MessageDetail = ({ message }) => {
    if (!message) {
      return (
        <div className="message-detail-empty">
          <i className="bi bi-envelope-open" style={{ fontSize: '3rem', color: '#d1d5db' }}></i>
          <p>Select a message to read</p>
        </div>
      );
    }
    
    const isUnclassified = message.scope_id === '_unclassified';
    const scopeInfo = !isUnclassified ? getScopeInfo(message.scope_id) : null;
    const sphereInfo = message.sphere_id ? getSphereInfo(message.sphere_id) : null;
    const pillColor = scopeInfo?.color || sphereInfo?.color || '#6b7280';
    
    const getSourceIcon = () => {
      switch (message.classification_source) {
        case 'user': return 'bi-person-fill';
        case 'ai': return 'bi-stars';
        case 'rule': return 'bi-lightning-fill';
        default: return null;
      }
    };
    
    const hasPriority = message.priority && message.priority !== 'normal';

    const isSent = message.gmail_is_sent;
    
    // Get recipient display name - prefer to_names, fallback to email username
    const getRecipientDisplay = () => {
      if (message.to_names && Array.isArray(message.to_names) && message.to_names[0]) {
        return message.to_names[0];
      }
      if (message.to_emails && Array.isArray(message.to_emails) && message.to_emails[0]) {
        return message.to_emails[0].split('@')[0];
      }
      return 'Unknown';
    };

    return (
      <div className="message-detail">
        {/* Unified Header */}
        <div className="message-header-unified">
          {/* Row 1: From/To + Timestamp */}
          <div className="header-correspondent">
            <div className="correspondent-line">
              <span className="correspondent-value">
                {isSent ? getRecipientDisplay() : (message.from_name || message.from_email?.split('@')[0] || 'Unknown')}
              </span>
              {isSent && <span className="correspondent-badge">Sent</span>}
            </div>
            <span className="header-timestamp">
              {message.gmail_internal_date && new Date(message.gmail_internal_date).toLocaleString('en-US', {
                month: 'short', day: 'numeric', year: 'numeric', hour: 'numeric', minute: '2-digit'
              })}
            </span>
          </div>

          {/* Row 2: Subject */}
          <h1 className="message-subject">{message.subject || '(no subject)'}</h1>

          {/* Row 3: Classification pill + Actions */}
          <div className="header-meta-row">
            <div className="header-pills">
              {/* Classification pill with sphere | scope | source */}
              {!isUnclassified && scopeInfo ? (
                <span 
                  className="header-chip classification"
                  style={{ '--chip-color': pillColor }}
                  onClick={() => openClassifyModal(message)}
                >
                  {sphereInfo && <span className="chip-sphere">{sphereInfo.name}</span>}
                  {sphereInfo && <span className="chip-divider">|</span>}
                  <span className="chip-scope">{scopeInfo.name}</span>
                  {getSourceIcon() && (
                    <>
                      <span className="chip-divider">|</span>
                      <i className={`bi ${getSourceIcon()} chip-source`} title={message.classification_source}></i>
                    </>
                  )}
                </span>
              ) : (
                <button className="header-chip unclassified" onClick={() => openClassifyModal(message)}>
                  <i className="bi bi-plus-lg"></i> Classify
                </button>
              )}
              {/* Priority pill */}
              {hasPriority && (
                <span className={`header-chip priority ${message.priority}`}>
                  <i className={`bi ${
                    message.priority === 'urgent' ? 'bi-exclamation-circle-fill' :
                    message.priority === 'high' ? 'bi-arrow-up-circle-fill' : 'bi-arrow-down-circle'
                  }`}></i>
                  {message.priority}
                </span>
              )}
            </div>
            <div className="header-actions">
              <button 
                className="action-icon-btn"
                onClick={() => openClassifyModal(message)}
                title="Edit classification"
              >
                <i className="bi bi-tag"></i>
              </button>
              <button 
                className="action-icon-btn"
                onClick={() => createRuleFromMessage(message)}
                title="Create rule"
              >
                <i className="bi bi-lightning"></i>
              </button>
              <button 
                className="action-icon-btn"
                onClick={() => handleViewHistory(message)}
                title="History"
              >
                <i className="bi bi-clock-history"></i>
              </button>
              <button 
                className="action-icon-btn"
                onClick={() => {
                  setRawEmailData(message);
                  setShowRawModal(true);
                }}
                title="View raw email data"
              >
                <i className="bi bi-code-slash"></i>
              </button>
              <button 
                className="action-icon-btn danger"
                onClick={() => handleDeleteMessage(message)}
                title="Delete"
              >
                <i className="bi bi-trash"></i>
              </button>
            </div>
          </div>
        </div>

        {/* Chat-style thread - show ALL messages in thread */}
        <div className="chat-thread">
          {/* AI Draft Response or Manual Reply Box (at top) */}
          <div className="chat-message ai-draft">
            <div className="chat-connector">
              <div className="connector-dot ai"></div>
            </div>
            {message.draft_response ? (
              <DraftResponseEditor 
                message={message}
                onNotify={setSyncResult}
              />
            ) : (
              <div className="manual-reply-box">
                <div className="manual-reply-header">
                  <i className="bi bi-pencil-square"></i>
                  <span>Reply</span>
                </div>
                <div className="manual-reply-actions">
                  <a 
                    href={`https://mail.google.com/mail/u/0/#inbox/${message.message_id}?compose=new`}
                    target="_blank"
                    rel="noopener noreferrer"
                    className="manual-reply-btn"
                  >
                    <i className="bi bi-envelope"></i>
                    Compose in Gmail
                  </a>
                </div>
              </div>
            )}
          </div>
          
          {/* All messages in thread (newest first for display) */}
          {[...threadMessages].reverse().map((threadMsg, idx) => {
            const msgIsSent = threadMsg.gmail_is_sent;
            const msgScopeInfo = threadMsg.scope_id !== '_unclassified' ? getScopeInfo(threadMsg.scope_id) : null;
            const msgSphereInfo = threadMsg.sphere_id ? getSphereInfo(threadMsg.sphere_id) : null;
            const msgColor = msgScopeInfo?.color || msgSphereInfo?.color || '#6b7280';
            
            const getSenderDisplay = () => {
              if (msgIsSent) return 'You';
              return threadMsg.from_name || threadMsg.from_email?.split('@')[0] || 'Unknown';
            };
            
            const getRecipientDisplay = () => {
              if (threadMsg.to_names && Array.isArray(threadMsg.to_names) && threadMsg.to_names[0]) {
                return threadMsg.to_names[0];
              }
              if (threadMsg.to_emails && Array.isArray(threadMsg.to_emails) && threadMsg.to_emails[0]) {
                return threadMsg.to_emails[0].split('@')[0];
              }
              return 'Unknown';
            };
            
            return (
              <div 
                key={threadMsg.message_id} 
                className={`chat-message ${msgIsSent ? 'sent' : 'received'}`} 
                style={{ '--bubble-color': msgColor }}
              >
                <div className="chat-connector">
                  <div className="connector-dot"></div>
                </div>
                <div className="chat-bubble">
                  <div className="chat-bubble-sender">
                    <span className="sender-name">
                      {getSenderDisplay()}
                      {msgIsSent && <span className="sender-recipient"> → {getRecipientDisplay()}</span>}
                    </span>
                    <span className="message-time">
                      {threadMsg.gmail_internal_date && new Date(threadMsg.gmail_internal_date).toLocaleString('en-US', {
                        month: 'short',
                        day: 'numeric',
                        hour: 'numeric',
                        minute: '2-digit',
                      })}
                    </span>
                  </div>
                  <div className="chat-bubble-body">
                    {threadMsg.body_html ? (
                      <iframe
                        srcDoc={`
                          <!DOCTYPE html>
                          <html>
                          <head>
                            <style>
                              body { 
                                font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
                                font-size: 14px;
                                line-height: 1.6;
                                color: #1f2937;
                                margin: 0;
                                padding: 14px;
                              }
                              a { color: #3b82f6; }
                              img { max-width: 100%; height: auto; }
                              blockquote { display: none; }
                              .gmail_quote, .gmail_attr { display: none; }
                            </style>
                          </head>
                          <body>${cleanEmailBody(threadMsg.body_html)}</body>
                          </html>
                        `}
                        className="chat-iframe"
                        sandbox="allow-same-origin allow-popups"
                        title="Email content"
                        onLoad={(e) => {
                          try {
                            const doc = e.target.contentDocument || e.target.contentWindow.document;
                            const height = doc.body.scrollHeight;
                            e.target.style.height = Math.max(80, height) + 'px';
                          } catch (err) {}
                        }}
                      />
                    ) : threadMsg.body_text ? (
                      <div className="chat-text-content">
                        {threadMsg.body_text.split(/\n(?=From:|On .* wrote:)/)[0]}
                      </div>
                    ) : (
                      <p className="text-muted" style={{ padding: '14px', margin: 0 }}>{threadMsg.snippet}</p>
                    )}
                  </div>
                </div>
              </div>
            );
          })}
          
          {/* Thread info badge */}
          {threadMessages.length > 1 && (
            <div className="thread-info-badge">
              <i className="bi bi-chat-dots"></i>
              {threadMessages.length} messages in thread
            </div>
          )}
        </div>
      </div>
    );
  };

  if (loading) {
    return (
      <div className="messages-page-container">
        <div className="tile messages-tile">
          <div className="tile-body d-flex justify-content-center align-items-center" style={{ minHeight: 400 }}>
            <Spinner animation="border" variant="secondary" />
          </div>
        </div>
      </div>
    );
  }

  return (
    <div className="messages-page-container">
      <div className="tile messages-tile">
        {/* Tile Header - Simplified */}
        <div className="tile-header messages-tile-header">
          <div className="messages-tile-title">
            <span className="tile-title">Messages</span>
            {activeScopeFilter && (
              <button 
                className="messages-scope-filter-badge"
                onClick={() => setActiveScopeFilter?.(null)}
                title="Click to clear filter"
                style={{ 
                  '--filter-color': activeScopeFilter === '_unclassified' 
                    ? '#6b7280' 
                    : (scopes.find(s => s.id === activeScopeFilter)?.color || getScopeColor?.(scopes.find(s => s.id === activeScopeFilter)) || '#6366f1')
                }}
              >
                {activeScopeFilter === '_unclassified' 
                  ? 'Unclassified' 
                  : scopes.find(s => s.id === activeScopeFilter)?.name || activeScopeFilter}
                <i className="bi bi-x-lg"></i>
              </button>
            )}
          </div>

          <div className="messages-tile-actions">
            {/* Filter Tabs */}
            <div className="messages-filter-tabs">
              <button 
                className={`filter-tab ${filter === 'all' ? 'active' : ''}`}
                onClick={() => setFilter('all')}
              >
                All <span className="tab-count">{filteredMessages.length}</span>
              </button>
              <button 
                className={`filter-tab ${filter === 'unread' ? 'active' : ''}`}
                onClick={() => setFilter('unread')}
              >
                Unread {stats.unread > 0 && <span className="tab-count highlight">{stats.unread}</span>}
              </button>
            </div>

            {/* Search */}
            <div className="messages-search-input">
              <i className="bi bi-search"></i>
              <input
                type="text"
                placeholder="Search messages..."
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
              />
              {searchQuery && (
                <button className="search-clear" onClick={() => setSearchQuery('')}>
                  <i className="bi bi-x"></i>
                </button>
              )}
            </div>

            {/* Sync Button */}
            <button 
              className="header-icon-btn"
              onClick={() => handleQuickSync()}
              disabled={syncing}
              title="Sync emails"
            >
              <i className={`bi bi-arrow-repeat ${syncing ? 'spinning' : ''}`}></i>
            </button>

            {/* More Actions Dropdown */}
            <Dropdown align="end">
              <Dropdown.Toggle as="button" className="header-icon-btn" title="More options">
                <i className="bi bi-three-dots-vertical"></i>
              </Dropdown.Toggle>
              <Dropdown.Menu>
                <Dropdown.Header>Sync</Dropdown.Header>
                <Dropdown.Item onClick={() => handleQuickSync()} disabled={syncing}>
                  <i className="bi bi-arrow-repeat me-2"></i>
                  Sync New Emails
                </Dropdown.Item>
                <Dropdown.Item onClick={() => setShowSyncModal(true)}>
                  <i className="bi bi-calendar-range me-2"></i>
                  Full Sync...
                </Dropdown.Item>
                {accounts.length > 1 && (
                  <>
                    <Dropdown.Divider />
                    <Dropdown.Header>Accounts</Dropdown.Header>
                    <Dropdown.Item onClick={() => setSelectedAccount(null)} active={!selectedAccount}>
                      All Accounts
                    </Dropdown.Item>
                    {accounts.map(account => (
                      <Dropdown.Item 
                        key={account.account_id}
                        onClick={() => setSelectedAccount(account.account_id)}
                        active={selectedAccount === account.account_id}
                      >
                        {account.email}
                      </Dropdown.Item>
                    ))}
                  </>
                )}
                <Dropdown.Divider />
                <Dropdown.Header>Rules</Dropdown.Header>
                <Dropdown.Item onClick={openRulesModal}>
                  <i className="bi bi-gear me-2"></i>
                  Manage Rules
                </Dropdown.Item>
                <Dropdown.Item onClick={handleApplyRules} disabled={applyingRules}>
                  <i className="bi bi-play-fill me-2"></i>
                  Apply Rules to Unclassified
                </Dropdown.Item>
                <Dropdown.Divider />
                <Dropdown.Item onClick={loadData}>
                  <i className="bi bi-arrow-clockwise me-2"></i>
                  Refresh List
                </Dropdown.Item>
                <Dropdown.Divider />
                <Dropdown.Item 
                  onClick={handleDeleteAllMessages}
                  className="text-danger"
                >
                  <i className="bi bi-trash me-2"></i>
                  Delete All Messages
                </Dropdown.Item>
              </Dropdown.Menu>
            </Dropdown>
          </div>
        </div>

        {/* Alerts */}
        {error && (
          <Alert variant="danger" className="m-3" dismissible onClose={() => setError(null)}>
            {error}
          </Alert>
        )}
        {syncResult && (
          <Alert variant={syncResult.type} className="m-3" dismissible onClose={() => setSyncResult(null)}>
            {syncResult.message}
          </Alert>
        )}

        {/* Tile Body - Messages Layout */}
        <div className="tile-body messages-tile-body">
          {filteredMessages.length === 0 ? (
            <div className="messages-empty">
              <i className="bi bi-inbox" style={{ fontSize: '3rem', color: '#d1d5db' }}></i>
              <p>No messages</p>
              <span>
                {searchQuery || selectedAccount || filter !== 'all'
                  ? 'Try adjusting your filters' 
                  : accounts.length === 0 
                    ? 'Connect a Gmail account to sync emails'
                    : 'Click Sync to fetch your emails'}
              </span>
              {accounts.length === 0 ? (
                <a href="#/accounts" className="btn btn-primary btn-sm mt-3">
                  <i className="bi bi-plus-circle me-2"></i>
                  Connect Account
                </a>
              ) : messages.length === 0 && (
                <button 
                  className="btn btn-primary btn-sm mt-3"
                  onClick={() => setShowSyncModal(true)}
                  disabled={syncing}
                >
                  <i className="bi bi-arrow-repeat me-2"></i> Full Sync
                </button>
              )}
            </div>
          ) : (
            <div className="messages-layout">
              {/* Messages List Panel */}
              <div className="messages-list-panel">
                {/* Compact List Toolbar */}
                <div className="messages-list-toolbar">
                  {/* Left: Select all checkbox + mailbox toggle */}
                  <div className="list-toolbar-left">
                    <label className="select-all-checkbox" title="Select all">
                      <input 
                        type="checkbox"
                        checked={selectedMessageIds.size > 0 && selectedMessageIds.size === filteredMessages.length}
                        ref={el => {
                          if (el) {
                            el.indeterminate = selectedMessageIds.size > 0 && selectedMessageIds.size < filteredMessages.length;
                          }
                        }}
                        onChange={(e) => {
                          if (e.target.checked) {
                            selectAllMessages();
                          } else {
                            clearSelection();
                          }
                        }}
                      />
                    </label>
                    
                    <div className="mailbox-toggle-compact">
                      <button 
                        className={`mailbox-btn-compact ${mailbox === 'inbox' ? 'active' : ''}`}
                        onClick={() => setMailbox('inbox')}
                        title="Inbox"
                      >
                        Inbox
                      </button>
                      <button 
                        className={`mailbox-btn-compact ${mailbox === 'sent' ? 'active' : ''}`}
                        onClick={() => setMailbox('sent')}
                        title="Sent"
                      >
                        Sent
                      </button>
                      <button 
                        className={`mailbox-btn-compact ${mailbox === 'all' ? 'active' : ''}`}
                        onClick={() => setMailbox('all')}
                        title="All"
                      >
                        All
                      </button>
                    </div>
                  </div>
                  
                  {/* Right: Bulk actions (visible when selection exists) */}
                  <div className={`list-toolbar-right ${selectedMessageIds.size > 0 ? 'visible' : ''}`}>
                    <span className="selection-count">{selectedMessageIds.size}</span>
                    <button 
                      className="toolbar-icon-btn"
                      onClick={handleBulkClassify}
                      disabled={bulkClassifying || selectedMessageIds.size === 0}
                      title="Label selected"
                    >
                      <i className="bi bi-tag"></i>
                    </button>
                    <button 
                      className="toolbar-icon-btn delete"
                      onClick={handleBulkDelete}
                      disabled={bulkDeleting || selectedMessageIds.size === 0}
                      title="Delete selected"
                    >
                      {bulkDeleting ? <Spinner animation="border" size="sm" /> : <i className="bi bi-trash"></i>}
                    </button>
                  </div>
                </div>
                
                {/* Messages List */}
                <div 
                  className="messages-list" 
                ref={messagesListRef}
                onScroll={handleScroll}
              >
                {filteredMessages.map(message => (
                  <MessageRow key={message.message_id} message={message} />
                ))}
                {/* Load more indicator */}
                {loadingMore && (
                  <div className="messages-loading-more">
                    <Spinner animation="border" size="sm" />
                    <span>Loading more...</span>
                  </div>
                )}
                {/* End of list indicator */}
                {!hasMore && messages.length > 0 && (
                  <div className="messages-end">
                    <span>Showing {messages.length} of {totalMessages} messages</span>
                  </div>
                )}
              </div>
              </div>{/* End messages-list-panel */}
              <div className="messages-detail-panel">
                <MessageDetail message={selectedMessage} />
              </div>
            </div>
          )}
        </div>
      </div>

      {/* Full Sync Modal */}
      <Modal show={showSyncModal} onHide={() => setShowSyncModal(false)}>
        <Modal.Header closeButton>
          <Modal.Title>Full Email Sync</Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Account</Form.Label>
              <Form.Select 
                value={syncOptions.accountId || ''}
                onChange={(e) => setSyncOptions({ ...syncOptions, accountId: e.target.value || null })}
              >
                <option value="">All Accounts</option>
                {accounts.map(account => (
                  <option key={account.account_id} value={account.account_id}>
                    {account.email}
                  </option>
                ))}
              </Form.Select>
            </Form.Group>
            
            <Form.Group className="mb-3">
              <Form.Label>Sync emails after</Form.Label>
              <Form.Control 
                type="date"
                value={syncOptions.afterDate}
                onChange={(e) => setSyncOptions({ ...syncOptions, afterDate: e.target.value })}
              />
              <Form.Text className="text-muted">
                Only fetch emails sent after this date
              </Form.Text>
            </Form.Group>
            
            <Form.Group className="mb-3">
              <Form.Label>Maximum emails per account</Form.Label>
              <Form.Select
                value={syncOptions.maxResults}
                onChange={(e) => setSyncOptions({ ...syncOptions, maxResults: parseInt(e.target.value) })}
              >
                <option value={100}>100</option>
                <option value={250}>250</option>
                <option value={500}>500</option>
                <option value={1000}>1000</option>
                <option value={2000}>2000</option>
                <option value={5000}>5000 (takes a few minutes)</option>
                <option value={50000}>All (fetch everything)</option>
              </Form.Select>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="secondary" onClick={() => setShowSyncModal(false)}>
            Cancel
          </Button>
          <Button variant="primary" onClick={handleFullSync} disabled={syncing}>
            {syncing ? (
              <><Spinner animation="border" size="sm" className="me-2" /> Syncing...</>
            ) : (
              <>Start Sync</>
            )}
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Raw Email Data Modal */}
      <Modal show={showRawModal} onHide={() => setShowRawModal(false)} size="lg">
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-code-slash me-2"></i>
            Raw Email Data
          </Modal.Title>
        </Modal.Header>
        <Modal.Body style={{ maxHeight: '70vh', overflow: 'auto' }}>
          {rawEmailData && (
            <div className="raw-email-content">
              <div className="raw-section mb-3">
                <h6 className="text-muted mb-2">Message Info</h6>
                <table className="table table-sm table-bordered">
                  <tbody>
                    <tr><td style={{width: '150px'}}><strong>Message ID</strong></td><td><code>{rawEmailData.message_id}</code></td></tr>
                    <tr><td><strong>Thread ID</strong></td><td><code>{rawEmailData.thread_id || 'N/A'}</code></td></tr>
                    <tr><td><strong>Is Sent</strong></td><td>{rawEmailData.gmail_is_sent ? '✓ Yes' : '✗ No'}</td></tr>
                    <tr><td><strong>Is Read</strong></td><td>{rawEmailData.is_read ? '✓ Yes' : '✗ No'}</td></tr>
                    <tr><td><strong>Internal Date</strong></td><td>{rawEmailData.gmail_internal_date}</td></tr>
                  </tbody>
                </table>
              </div>

              <div className="raw-section mb-3">
                <h6 className="text-muted mb-2">Headers</h6>
                <table className="table table-sm table-bordered">
                  <tbody>
                    <tr><td style={{width: '150px'}}><strong>Subject</strong></td><td>{rawEmailData.subject}</td></tr>
                    <tr><td><strong>From</strong></td><td>{rawEmailData.from_name} &lt;{rawEmailData.from_email}&gt;</td></tr>
                    <tr><td><strong>To (emails)</strong></td><td>{Array.isArray(rawEmailData.to_emails) ? rawEmailData.to_emails.join(', ') : rawEmailData.to_emails}</td></tr>
                    <tr><td><strong>To (names)</strong></td><td>{Array.isArray(rawEmailData.to_names) ? rawEmailData.to_names.filter(Boolean).join(', ') : rawEmailData.to_names || 'N/A'}</td></tr>
                    <tr><td><strong>CC</strong></td><td>{rawEmailData.cc_emails || 'N/A'}</td></tr>
                    <tr><td><strong>Reply-To</strong></td><td>{rawEmailData.reply_to || 'N/A'}</td></tr>
                  </tbody>
                </table>
              </div>

              <div className="raw-section mb-3">
                <h6 className="text-muted mb-2">Classification</h6>
                <table className="table table-sm table-bordered">
                  <tbody>
                    <tr><td style={{width: '150px'}}><strong>Sphere</strong></td><td>{rawEmailData.sphere_id || 'N/A'}</td></tr>
                    <tr><td><strong>Scope</strong></td><td>{rawEmailData.scope_id || 'N/A'}</td></tr>
                    <tr><td><strong>Priority</strong></td><td>{rawEmailData.priority || 'N/A'}</td></tr>
                    <tr><td><strong>Source</strong></td><td>{rawEmailData.classification_source || 'N/A'}</td></tr>
                  </tbody>
                </table>
              </div>

              <div className="raw-section mb-3">
                <h6 className="text-muted mb-2">Body (Plain Text)</h6>
                <pre style={{ 
                  background: '#f8f9fa', 
                  padding: '12px', 
                  borderRadius: '6px', 
                  fontSize: '0.8rem',
                  maxHeight: '200px',
                  overflow: 'auto',
                  whiteSpace: 'pre-wrap',
                  wordBreak: 'break-word'
                }}>
                  {rawEmailData.body_text || '(no plain text body)'}
                </pre>
              </div>

              <div className="raw-section mb-3">
                <h6 className="text-muted mb-2">Body (HTML)</h6>
                <pre style={{ 
                  background: '#f8f9fa', 
                  padding: '12px', 
                  borderRadius: '6px', 
                  fontSize: '0.75rem',
                  maxHeight: '200px',
                  overflow: 'auto',
                  whiteSpace: 'pre-wrap',
                  wordBreak: 'break-word'
                }}>
                  {rawEmailData.body_html || '(no HTML body)'}
                </pre>
              </div>

              <div className="raw-section">
                <h6 className="text-muted mb-2">Full JSON</h6>
                <pre style={{ 
                  background: '#1e293b', 
                  color: '#e2e8f0',
                  padding: '12px', 
                  borderRadius: '6px', 
                  fontSize: '0.7rem',
                  maxHeight: '300px',
                  overflow: 'auto'
                }}>
                  {JSON.stringify(rawEmailData, null, 2)}
                </pre>
              </div>
            </div>
          )}
        </Modal.Body>
        <Modal.Footer>
          <Button 
            variant="outline-secondary" 
            size="sm"
            onClick={() => {
              navigator.clipboard.writeText(JSON.stringify(rawEmailData, null, 2));
            }}
          >
            <i className="bi bi-clipboard me-1"></i>
            Copy JSON
          </Button>
          <Button variant="secondary" onClick={() => setShowRawModal(false)}>
            Close
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Classification Modal */}
      <Modal show={showClassifyModal} onHide={() => setShowClassifyModal(false)}>
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-tag me-2"></i>
            Classify Message
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          {classifyingMessage && (
            <div className="classify-message-preview mb-3 p-2 bg-light rounded">
              <strong>{classifyingMessage.subject || '(no subject)'}</strong>
              <div className="text-muted small">
                From: {classifyingMessage.from_name || classifyingMessage.from_email}
              </div>
            </div>
          )}
          
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Sphere</Form.Label>
              <Form.Select 
                value={classifyForm.sphere_id}
                onChange={(e) => {
                  const sphereId = e.target.value;
                  setClassifyForm({ ...classifyForm, sphere_id: sphereId, scope_id: '' });
                }}
              >
                <option value="">-- Select Sphere --</option>
                {spheres.map(sphere => (
                  <option key={sphere.id} value={sphere.id}>
                    {sphere.name}
                  </option>
                ))}
              </Form.Select>
            </Form.Group>
            
            <Form.Group className="mb-3">
              <Form.Label>Scope</Form.Label>
              <Form.Select 
                value={classifyForm.scope_id}
                onChange={(e) => setClassifyForm({ ...classifyForm, scope_id: e.target.value })}
              >
                <option value="">-- Select Scope --</option>
                {classifyForm.sphere_id && scopesBySphere[classifyForm.sphere_id]?.map(scope => (
                  <option key={scope.id} value={scope.id}>
                    {scope.name}
                  </option>
                ))}
                {!classifyForm.sphere_id && scopes.map(scope => (
                  <option key={scope.id} value={scope.id}>
                    {scope.fullName || scope.name}
                  </option>
                ))}
              </Form.Select>
              <Form.Text className="text-muted">
                {classifyForm.sphere_id ? 'Select a scope within the chosen sphere' : 'Select a sphere first, or pick any scope'}
              </Form.Text>
            </Form.Group>
            
            <Form.Group className="mb-3">
              <Form.Label>Reason (optional)</Form.Label>
              <Form.Control 
                as="textarea"
                rows={2}
                placeholder="Why is this being classified here?"
                value={classifyForm.reason}
                onChange={(e) => setClassifyForm({ ...classifyForm, reason: e.target.value })}
              />
              <Form.Text className="text-muted">
                This helps train the AI for future auto-classification
              </Form.Text>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="secondary" onClick={() => setShowClassifyModal(false)}>
            Cancel
          </Button>
          <Button 
            variant="primary" 
            onClick={handleClassify} 
            disabled={classifying || (!classifyForm.scope_id && !classifyForm.sphere_id)}
          >
            {classifying ? (
              <><Spinner animation="border" size="sm" className="me-2" /> Saving...</>
            ) : (
              <><i className="bi bi-check me-2"></i> Save Classification</>
            )}
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Bulk Classification Modal */}
      <Modal show={bulkClassifyModalOpen} onHide={() => setBulkClassifyModalOpen(false)}>
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-tags me-2"></i>
            Label {selectedMessageIds.size} Messages
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          <div className="bulk-classify-info mb-3 p-2 bg-light rounded">
            <i className="bi bi-info-circle me-2"></i>
            Applying label to <strong>{selectedMessageIds.size}</strong> selected messages
          </div>
          
          <Form>
            <Form.Group className="mb-3">
              <Form.Label>Sphere</Form.Label>
              <Form.Select 
                value={classifyForm.sphere_id}
                onChange={(e) => {
                  const sphereId = e.target.value;
                  setClassifyForm({ ...classifyForm, sphere_id: sphereId, scope_id: '' });
                }}
              >
                <option value="">-- Select Sphere --</option>
                {spheres.map(sphere => (
                  <option key={sphere.id} value={sphere.id}>
                    {sphere.name}
                  </option>
                ))}
              </Form.Select>
            </Form.Group>
            
            <Form.Group className="mb-3">
              <Form.Label>Scope *</Form.Label>
              <Form.Select 
                value={classifyForm.scope_id}
                onChange={(e) => setClassifyForm({ ...classifyForm, scope_id: e.target.value })}
              >
                <option value="">-- Select Scope --</option>
                {classifyForm.sphere_id && scopesBySphere[classifyForm.sphere_id]?.map(scope => (
                  <option key={scope.id} value={scope.id}>
                    {scope.name}
                  </option>
                ))}
                {!classifyForm.sphere_id && scopes.map(scope => (
                  <option key={scope.id} value={scope.id}>
                    {scope.fullName || scope.name}
                  </option>
                ))}
              </Form.Select>
              <Form.Text className="text-muted">
                {classifyForm.sphere_id ? 'Select a scope within the chosen sphere' : 'Select a sphere first, or pick any scope'}
              </Form.Text>
            </Form.Group>
          </Form>
        </Modal.Body>
        <Modal.Footer>
          <Button variant="secondary" onClick={() => setBulkClassifyModalOpen(false)}>
            Cancel
          </Button>
          <Button 
            variant="primary" 
            onClick={submitBulkClassify} 
            disabled={bulkClassifying || !classifyForm.scope_id}
          >
            {bulkClassifying ? (
              <><Spinner animation="border" size="sm" className="me-2" /> Labeling...</>
            ) : (
              <><i className="bi bi-check me-2"></i> Apply to {selectedMessageIds.size} Messages</>
            )}
          </Button>
        </Modal.Footer>
      </Modal>

      {/* History Modal */}
      <Modal show={showHistoryModal} onHide={() => setShowHistoryModal(false)}>
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-clock-history me-2"></i>
            Classification History
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          {messageHistory.length === 0 ? (
            <p className="text-muted text-center py-4">
              No classification history yet
            </p>
          ) : (
            <div className="history-list">
              {messageHistory.map((entry, idx) => {
                // Format field value for display
                const formatValue = (field, val) => {
                  if (val === null || val === undefined || val === '_unclassified') {
                    return field === 'scope_id' ? 'Unclassified' : '(none)';
                  }
                  if (field === 'scope_id') {
                    return scopes.find(s => s.id === val)?.name || val;
                  }
                  if (field === 'sphere_id') {
                    return spheres.find(s => s.id === val)?.name || val;
                  }
                  return val;
                };
                
                // Get changes array (new format from bronze_entity_changelog)
                const changes = entry.changes || [];
                const scopeChange = changes.find(c => c.field === 'scope_id');
                const sphereChange = changes.find(c => c.field === 'sphere_id');
                
                // Build display strings
                const fromParts = [];
                const toParts = [];
                
                if (scopeChange) {
                  fromParts.push(formatValue('scope_id', scopeChange.from));
                  toParts.push(formatValue('scope_id', scopeChange.to));
                }
                if (sphereChange) {
                  const fromSphere = formatValue('sphere_id', sphereChange.from);
                  const toSphere = formatValue('sphere_id', sphereChange.to);
                  if (fromSphere !== '(none)') fromParts.push(fromSphere);
                  if (toSphere !== '(none)') toParts.push(toSphere);
                }
                
                const fromDisplay = fromParts.join(' / ') || 'Unclassified';
                const toDisplay = toParts.join(' / ') || 'Unclassified';
                
                // Get source label
                const getSourceLabel = () => {
                  switch (entry.change_source) {
                    case 'manual': return <><i className="bi bi-person-fill"></i> Manual</>;
                    case 'user': return <><i className="bi bi-person-fill"></i> Manual</>;
                    case 'argus-ai': return <><i className="bi bi-robot"></i> Argus AI</>;
                    case 'ai': return <><i className="bi bi-robot"></i> AI</>;
                    case 'rule': return <><i className="bi bi-gear-fill"></i> Rule</>;
                    default: return <><i className="bi bi-gear"></i> {entry.change_source}</>;
                  }
                };
                
                return (
                  <div key={entry.changelog_id || idx} className="history-entry">
                    <div className="history-entry-header">
                      <span className={`history-source ${entry.change_source}`}>
                        {getSourceLabel()}
                      </span>
                      <span className="history-time">
                        {new Date(entry.created_at).toLocaleString()}
                      </span>
                    </div>
                    <div className="history-entry-content">
                      <span className="old-value">{fromDisplay}</span>
                      <i className="bi bi-arrow-right mx-2"></i>
                      <span className="new-value">{toDisplay}</span>
                    </div>
                    {entry.reasoning && (
                      <div className="history-entry-reason">
                        <i className="bi bi-info-circle me-1"></i>
                        {entry.reasoning}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          )}
        </Modal.Body>
        <Modal.Footer>
          <Button variant="secondary" onClick={() => setShowHistoryModal(false)}>
            Close
          </Button>
        </Modal.Footer>
      </Modal>

      {/* Rules Management Modal */}
      <Modal show={showRulesModal} onHide={() => { setShowRulesModal(false); setShowRuleEditor(false); }} size="lg">
        <Modal.Header closeButton>
          <Modal.Title>
            <i className="bi bi-gear me-2"></i>
            Classification Rules
          </Modal.Title>
        </Modal.Header>
        <Modal.Body>
          {showRuleEditor ? (
            <div className="rule-editor">
              <h6 className="mb-3">{editingRule ? 'Edit Rule' : 'New Rule'}</h6>
              <Form>
                <Form.Group className="mb-3">
                  <Form.Label>Rule Name *</Form.Label>
                  <Form.Control
                    type="text"
                    placeholder="e.g., Codametrix emails"
                    value={ruleForm.name}
                    onChange={(e) => setRuleForm({ ...ruleForm, name: e.target.value })}
                  />
                </Form.Group>

                <div className="rule-conditions mb-3">
                  <h6 className="text-muted mb-2">Match Conditions (any specified will be AND'd)</h6>
                  
                  <Form.Group className="mb-2">
                    <Form.Label>From Email (exact match)</Form.Label>
                    <Form.Control
                      type="email"
                      placeholder="e.g., notifications@github.com"
                      value={ruleForm.matchFromEmail}
                      onChange={(e) => setRuleForm({ ...ruleForm, matchFromEmail: e.target.value })}
                    />
                  </Form.Group>

                  <Form.Group className="mb-2">
                    <Form.Label>From Domain</Form.Label>
                    <Form.Control
                      type="text"
                      placeholder="e.g., codametrix.com"
                      value={ruleForm.matchFromDomain}
                      onChange={(e) => setRuleForm({ ...ruleForm, matchFromDomain: e.target.value })}
                    />
                  </Form.Group>

                  <Form.Group className="mb-2">
                    <Form.Label>Subject Contains</Form.Label>
                    <Form.Control
                      type="text"
                      placeholder="e.g., Invoice"
                      value={ruleForm.matchSubjectContains}
                      onChange={(e) => setRuleForm({ ...ruleForm, matchSubjectContains: e.target.value })}
                    />
                  </Form.Group>
                </div>

                <div className="rule-assignment mb-3">
                  <h6 className="text-muted mb-2">Assign To</h6>
                  
                  <Form.Group className="mb-2">
                    <Form.Label>Sphere</Form.Label>
                    <Form.Select
                      value={ruleForm.assignSphereId}
                      onChange={(e) => setRuleForm({ ...ruleForm, assignSphereId: e.target.value, assignScopeId: '' })}
                    >
                      <option value="">Select Sphere...</option>
                      {spheres.map(sphere => (
                        <option key={sphere.id} value={sphere.id}>{sphere.name}</option>
                      ))}
                    </Form.Select>
                  </Form.Group>

                  <Form.Group className="mb-2">
                    <Form.Label>Scope *</Form.Label>
                    <Form.Select
                      value={ruleForm.assignScopeId}
                      onChange={(e) => setRuleForm({ ...ruleForm, assignScopeId: e.target.value })}
                    >
                      <option value="">Select Scope...</option>
                      {scopes
                        .filter(s => !ruleForm.assignSphereId || s.sphereId === ruleForm.assignSphereId)
                        .map(scope => (
                          <option key={scope.id} value={scope.id}>{scope.fullName || scope.name}</option>
                        ))
                      }
                    </Form.Select>
                  </Form.Group>

                  <Form.Group className="mb-2">
                    <Form.Label>Priority (lower = higher priority)</Form.Label>
                    <Form.Control
                      type="number"
                      min="0"
                      max="1000"
                      value={ruleForm.priority}
                      onChange={(e) => setRuleForm({ ...ruleForm, priority: parseInt(e.target.value) || 100 })}
                    />
                    <Form.Text className="text-muted">Rules are applied in priority order (0-1000)</Form.Text>
                  </Form.Group>
                </div>
              </Form>
            </div>
          ) : (
            <div className="rules-list">
              {loadingRules ? (
                <div className="text-center py-4">
                  <Spinner animation="border" size="sm" />
                  <span className="ms-2">Loading rules...</span>
                </div>
              ) : rules.length === 0 ? (
                <div className="text-center py-4 text-muted">
                  <i className="bi bi-inbox fs-1 d-block mb-2"></i>
                  <p>No rules yet. Create your first rule to auto-classify emails.</p>
                </div>
              ) : (
                <div className="rules-table">
                  {rules.map(rule => (
                    <div key={rule.id} className={`rule-row ${!rule.isActive ? 'disabled' : ''}`}>
                      <div className="rule-info">
                        <div className="rule-name">{rule.name}</div>
                        <div className="rule-conditions">
                          {rule.matchFromEmail && <span className="rule-condition">From: {rule.matchFromEmail}</span>}
                          {rule.matchFromDomain && <span className="rule-condition">Domain: {rule.matchFromDomain}</span>}
                          {rule.matchSubjectContains && <span className="rule-condition">Subject: {rule.matchSubjectContains}</span>}
                        </div>
                        <div className="rule-target">
                          <i className="bi bi-arrow-right me-1"></i>
                          {rule.scopeFullName || rule.scopeName || rule.assignScopeId}
                        </div>
                        <div className="rule-stats">
                          <span className="text-muted">Applied {rule.timesApplied || 0} times</span>
                          {rule.lastAppliedAt && (
                            <span className="text-muted ms-2">
                              (last: {new Date(rule.lastAppliedAt).toLocaleDateString()})
                            </span>
                          )}
                        </div>
                      </div>
                      <div className="rule-actions">
                        <Button 
                          variant="outline-secondary" 
                          size="sm" 
                          onClick={() => openRuleEditor(rule)}
                        >
                          <i className="bi bi-pencil"></i>
                        </Button>
                        <Button 
                          variant="outline-danger" 
                          size="sm"
                          onClick={() => handleDeleteRule(rule.id)}
                        >
                          <i className="bi bi-trash"></i>
                        </Button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </Modal.Body>
        <Modal.Footer>
          {showRuleEditor ? (
            <>
              <Button variant="outline-secondary" onClick={() => setShowRuleEditor(false)}>
                Cancel
              </Button>
              <Button 
                variant="primary" 
                onClick={handleSaveRule}
                disabled={!ruleForm.name || !ruleForm.assignScopeId || savingRule}
              >
                {savingRule ? <Spinner animation="border" size="sm" /> : (editingRule ? 'Save Changes' : 'Create Rule')}
              </Button>
            </>
          ) : (
            <>
              <Button variant="outline-secondary" onClick={() => setShowRulesModal(false)}>
                Close
              </Button>
              <Button variant="primary" onClick={() => openRuleEditor()}>
                <i className="bi bi-plus-lg me-1"></i>
                New Rule
              </Button>
            </>
          )}
        </Modal.Footer>
      </Modal>

      {/* Page-specific styles */}
      <style>{`
        .messages-unread-badge {
          background: #ef4444;
          color: white;
          font-size: 0.7rem;
          padding: 2px 8px;
          border-radius: 10px;
          margin-left: 8px;
        }
        
        .sync-dropdown-btn {
          display: flex;
          align-items: center;
        }
        
        .messages-filter-tabs {
          display: flex;
          gap: 2px;
          background: #f3f4f6;
          padding: 2px;
          border-radius: 6px;
        }
        
        .filter-tab {
          padding: 4px 12px;
          border: none;
          background: transparent;
          border-radius: 4px;
          font-size: 0.8rem;
          color: #6b7280;
          cursor: pointer;
          display: flex;
          align-items: center;
          gap: 4px;
        }
        
        .filter-tab:hover {
          background: #e5e7eb;
        }
        
        .filter-tab.active {
          background: white;
          color: #111827;
          box-shadow: 0 1px 2px rgba(0,0,0,0.05);
        }
        
        .filter-tab .badge {
          background: #ef4444;
          color: white;
          font-size: 0.65rem;
          padding: 1px 5px;
          border-radius: 8px;
        }
        
        .message-star {
          border: none;
          background: transparent;
          color: #d1d5db;
          padding: 4px;
          cursor: pointer;
          flex-shrink: 0;
        }
        
        .message-star:hover {
          color: #fbbf24;
        }
        
        .message-star.starred {
          color: #fbbf24;
        }
        
        .star-btn, .delete-btn {
          border: none;
          background: transparent;
          color: #d1d5db;
          font-size: 1.1rem;
          cursor: pointer;
          padding: 4px 8px;
        }
        
        .star-btn:hover, .star-btn.starred {
          color: #fbbf24;
        }
        
        .delete-btn:hover {
          color: #ef4444;
        }
        
        .message-account {
          display: flex;
          align-items: center;
          gap: 4px;
          font-size: 0.7rem;
          color: #9ca3af;
          margin-top: 4px;
        }
        
        .message-labels {
          display: flex;
          flex-wrap: wrap;
          gap: 4px;
          margin-bottom: 16px;
        }
        
        .message-label {
          background: #e5e7eb;
          color: #374151;
          font-size: 0.7rem;
          padding: 2px 8px;
          border-radius: 4px;
        }
        
        .message-detail-email {
          font-size: 0.8rem;
          color: #6b7280;
        }
        
        .email-iframe {
          width: 100%;
          min-height: 400px;
          border: none;
          background: white;
        }
        
        .email-text-content {
          font-family: inherit;
          white-space: pre-wrap;
          font-size: 0.9rem;
          line-height: 1.6;
          margin: 0;
          background: #f9fafb;
          padding: 16px;
          border-radius: 8px;
        }
        
        .messages-empty {
          display: flex;
          flex-direction: column;
          align-items: center;
          justify-content: center;
          padding: 60px 20px;
          color: #6b7280;
        }
        
        .messages-empty p {
          margin: 16px 0 4px;
          font-weight: 500;
        }
        
        .messages-empty span {
          font-size: 0.85rem;
          color: #9ca3af;
        }
        
        .message-detail-meta {
          display: flex;
          align-items: center;
          gap: 4px;
        }
        
        .action-badge {
          display: inline-flex;
          align-items: center;
          gap: 4px;
          padding: 6px 12px;
          border: 1px solid #e5e7eb;
          background: white;
          border-radius: 6px;
          font-size: 0.8rem;
          color: #374151;
          text-decoration: none;
          cursor: pointer;
        }
        
        .action-badge:hover {
          background: #f9fafb;
          color: #111827;
        }
        
        .action-badge:disabled {
          opacity: 0.5;
          cursor: not-allowed;
        }
        
        /* Classification styles */
        .message-header-right {
          display: flex;
          align-items: center;
          gap: 8px;
        }
        
        /* Classification Pill - combined scope/sphere + source icon */
        .classification-pill {
          display: inline-flex;
          align-items: center;
          gap: 6px;
          font-size: 0.65rem;
          padding: 2px 8px;
          border-radius: 4px;
          border: 1px solid;
          white-space: nowrap;
          font-weight: 500;
        }
        
        .classification-pill.large {
          font-size: 0.8rem;
          padding: 4px 12px;
          border-radius: 6px;
        }
        
        .classification-pill .pill-label {
          display: inline;
        }
        
        .classification-pill .pill-divider {
          opacity: 0.4;
          font-weight: 300;
        }
        
        .classification-pill.unclassified {
          background: #fef3c7;
          color: #92400e;
          border-color: #f59e0b;
        }
        
        .message-classification {
          display: flex;
          align-items: center;
          justify-content: space-between;
          padding: 12px 16px;
          background: #f9fafb;
          border-radius: 8px;
          margin-bottom: 16px;
        }
        
        .classification-badges {
          display: flex;
          align-items: center;
          gap: 8px;
          flex-wrap: wrap;
        }
        
        .classification-source.pending {
          background: #fef3c7;
          color: #92400e;
        }
        
        .classification-actions {
          display: flex;
          gap: 4px;
        }
        
        .classify-btn, .history-btn, .create-rule-btn {
          display: inline-flex;
          align-items: center;
          gap: 4px;
          padding: 6px 12px;
          border: 1px solid #e5e7eb;
          background: white;
          border-radius: 6px;
          font-size: 0.8rem;
          color: #374151;
          cursor: pointer;
        }
        
        .classify-btn:hover, .history-btn:hover, .create-rule-btn:hover {
          background: #f3f4f6;
          border-color: #d1d5db;
        }
        
        .history-btn {
          padding: 6px 8px;
        }
        
        .create-rule-btn {
          color: #059669;
          border-color: #10b981;
        }
        
        .create-rule-btn:hover {
          background: #ecfdf5;
        }
        
        /* History modal styles */
        .history-list {
          display: flex;
          flex-direction: column;
          gap: 12px;
        }
        
        .history-entry {
          padding: 12px;
          background: #f9fafb;
          border-radius: 8px;
          border-left: 3px solid #e5e7eb;
        }
        
        .history-entry-header {
          display: flex;
          justify-content: space-between;
          align-items: center;
          margin-bottom: 8px;
        }
        
        .history-source {
          font-size: 0.75rem;
          padding: 2px 8px;
          border-radius: 4px;
          display: inline-flex;
          align-items: center;
          gap: 4px;
        }
        
        .history-source.user,
        .history-source.manual {
          background: #dbeafe;
          color: #1e40af;
        }
        
        .history-source.ai,
        .history-source.argus-ai {
          background: #f3e8ff;
          color: #7c3aed;
        }
        
        .history-source.rule {
          background: #dcfce7;
          color: #166534;
        }
        
        .history-source.ai-legacy {
          background: #f3e8ff;
          color: #7c3aed;
        }
        
        .history-time {
          font-size: 0.75rem;
          color: #6b7280;
        }
        
        .history-entry-content {
          font-size: 0.85rem;
        }
        
        .old-value {
          text-decoration: line-through;
          color: #ef4444;
          margin: 0 4px;
        }
        
        .new-value {
          color: #10b981;
          font-weight: 500;
        }
        
        .history-entry-reason {
          margin-top: 8px;
          font-size: 0.8rem;
          color: #6b7280;
          font-style: italic;
        }
        
        .classify-message-preview {
          border-left: 3px solid #3b82f6;
        }
        
        /* Rules modal styles */
        .rules-table {
          display: flex;
          flex-direction: column;
          gap: 8px;
        }
        
        .rule-row {
          display: flex;
          justify-content: space-between;
          align-items: flex-start;
          padding: 12px;
          background: #f9fafb;
          border-radius: 8px;
          border: 1px solid #e5e7eb;
        }
        
        .rule-row.disabled {
          opacity: 0.5;
        }
        
        .rule-info {
          flex: 1;
        }
        
        .rule-name {
          font-weight: 600;
          color: #1f2937;
          margin-bottom: 4px;
        }
        
        .rule-conditions {
          display: flex;
          flex-wrap: wrap;
          gap: 8px;
          margin-bottom: 4px;
        }
        
        .rule-condition {
          font-size: 0.75rem;
          padding: 2px 6px;
          background: #e5e7eb;
          border-radius: 4px;
          color: #4b5563;
        }
        
        .rule-target {
          font-size: 0.85rem;
          color: #10b981;
          font-weight: 500;
        }
        
        .rule-stats {
          font-size: 0.75rem;
          margin-top: 4px;
        }
        
        .rule-actions {
          display: flex;
          gap: 4px;
        }
        
        .rule-editor h6 {
          color: #374151;
        }
        
        .rule-conditions h6,
        .rule-assignment h6 {
          font-size: 0.8rem;
          text-transform: uppercase;
          letter-spacing: 0.05em;
        }
      `}</style>
    </div>
  );
};

export default MessagesPage;
