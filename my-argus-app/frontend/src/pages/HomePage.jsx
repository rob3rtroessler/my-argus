import React, { useState, useEffect, useMemo } from 'react';
import { useOutletContext, Link } from 'react-router-dom';
import { Button, ButtonGroup, Form } from 'react-bootstrap';
import api from '@/services/api';
import { 
  taskService, 
  eventService, 
  taskBlockService, 
  messageService, 
  zettelService, 
  scopeService,
  sphereService 
} from '@/services/storage';
import DayColumn from '@/components/calendar/DayColumn';

/**
 * HomePage
 * 
 * Dashboard with:
 * - Top: Calendar (2/3) + Decisions (1/3)
 * - Bottom: Action-oriented module cards with AI quick actions
 */
const HomePage = () => {
  const { scopes = [], activeScopeFilter, getScopeColor } = useOutletContext() || {};
  
  // Data states
  const [tasks, setTasks] = useState([]);
  const [events, setEvents] = useState([]);
  const [taskBlocks, setTaskBlocks] = useState([]);
  const [messages, setMessages] = useState([]);
  const [notes, setNotes] = useState([]);
  const [spheres, setSpheres] = useState([]);
  const [health, setHealth] = useState(null);
  const [loadingHealth, setLoadingHealth] = useState(true);
  
  // Calendar state
  const [currentDate, setCurrentDate] = useState(new Date());
  const startHour = 6;
  const endHour = 22;
  const hourHeight = 48;

  // Decision state
  const [dismissedDecisions, setDismissedDecisions] = useState([]);

  // Action loading states
  const [actionLoading, setActionLoading] = useState({});

  useEffect(() => {
    loadData();
    checkHealth();
  }, []);

  const loadData = () => {
    setTasks(taskService.getAll());
    setEvents(eventService.getAll());
    setTaskBlocks(taskBlockService.getAll());
    setMessages(messageService.getAll());
    setNotes(zettelService.getAll());
    setSpheres(sphereService.getAll());
  };

  const checkHealth = () => {
    Promise.all([
      api.get('/health').catch(() => ({ status: 'error' })),
      api.get('/health/db').catch(() => ({ status: 'error', database: 'disconnected' }))
    ]).then(([basic, db]) => {
      setHealth({ basic, db });
      setLoadingHealth(false);
    });
  };

  const getScope = (scopeId) => scopes.find(s => s.id === scopeId);

  // ============ CALENDAR SECTION ============
  const weekDates = useMemo(() => {
    const dates = [];
    const startOfWeek = new Date(currentDate);
    const day = startOfWeek.getDay();
    startOfWeek.setDate(startOfWeek.getDate() - day);
    
    for (let i = 0; i < 7; i++) {
      const date = new Date(startOfWeek);
      date.setDate(date.getDate() + i);
      dates.push(date);
    }
    return dates;
  }, [currentDate]);

  const allCalendarItems = useMemo(() => [...events, ...taskBlocks], [events, taskBlocks]);
  
  const filteredCalendarItems = useMemo(() => {
    if (!activeScopeFilter) return allCalendarItems;
    return allCalendarItems.filter(item => item.scopeId === activeScopeFilter);
  }, [allCalendarItems, activeScopeFilter]);

  const getItemsForDate = (date) => {
    const dateStr = date.toDateString();
    return filteredCalendarItems.filter(item => {
      const itemDate = new Date(item.start).toDateString();
      return itemDate === dateStr;
    });
  };

  const isToday = (date) => date.toDateString() === new Date().toDateString();

  const bucketsForCalendar = useMemo(() => {
    return scopes.map(scope => ({
      ...scope,
      color: getScopeColor ? getScopeColor(scope) : scope.color,
      bucketId: scope.id,
    }));
  }, [scopes, getScopeColor]);

  const navigateWeek = (direction) => {
    const newDate = new Date(currentDate);
    newDate.setDate(newDate.getDate() + (direction * 7));
    setCurrentDate(newDate);
  };

  const goToToday = () => setCurrentDate(new Date());

  const weekRangeStr = useMemo(() => {
    const start = weekDates[0];
    const end = weekDates[6];
    const startMonth = start.toLocaleDateString('en-US', { month: 'short' });
    const endMonth = end.toLocaleDateString('en-US', { month: 'short' });
    
    if (startMonth === endMonth) {
      return `${startMonth} ${start.getDate()} - ${end.getDate()}`;
    }
    return `${startMonth} ${start.getDate()} - ${endMonth} ${end.getDate()}`;
  }, [weekDates]);

  // ============ DECISIONS SECTION ============
  const today = new Date();
  today.setHours(0, 0, 0, 0);

  const decisions = useMemo(() => {
    const items = [];
    const now = new Date();
    const todayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate());

    // Task-based decisions
    tasks.filter(t => !t.completed).forEach(task => {
      const scope = getScope(task.scopeId);
      const dueDate = task.dueDate ? new Date(task.dueDate) : null;
      
      if (dueDate && dueDate < todayStart) {
        items.push({
          id: `task-overdue-${task.id}`,
          type: 'reschedule',
          icon: 'bi-calendar-x',
          question: `Reschedule "${task.title}"?`,
          detail: `Overdue by ${Math.ceil((todayStart - dueDate) / (1000 * 60 * 60 * 24))} days`,
          scope,
        });
      } else if (dueDate && dueDate.getTime() === todayStart.getTime()) {
        items.push({
          id: `task-today-${task.id}`,
          type: 'schedule',
          icon: 'bi-clock',
          question: `Block time for "${task.title}"?`,
          detail: `Due today`,
          scope,
        });
      }
    });

    // Message-based decisions
    messages.filter(m => m.unread).slice(0, 3).forEach(message => {
      const messageScopes = (message.scopeIds || []).map(id => getScope(id)).filter(Boolean);
      items.push({
        id: `message-reply-${message.id}`,
        type: 'reply',
        icon: 'bi-reply',
        question: `Reply to ${message.from}?`,
        detail: message.subject || message.snippet?.substring(0, 40) + '...',
        scope: messageScopes[0],
      });
    });

    // Event-based decisions
    events.forEach(event => {
      const eventDate = new Date(event.start);
      const tomorrow = new Date(todayStart);
      tomorrow.setDate(tomorrow.getDate() + 1);
      
      if (eventDate >= todayStart && eventDate < tomorrow) {
        const scope = getScope(event.scopeId);
        items.push({
          id: `event-prepare-${event.id}`,
          type: 'prepare',
          icon: 'bi-journal-check',
          question: `Prepare for "${event.title}"?`,
          detail: `Today at ${eventDate.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' })}`,
          scope,
        });
      }
    });

    return items
      .filter(d => !dismissedDecisions.includes(d.id))
      .slice(0, 8);
  }, [tasks, messages, events, scopes, dismissedDecisions]);

  const handleDecision = (decisionId, approved) => {
    setDismissedDecisions(prev => [...prev, decisionId]);
  };

  // ============ MODULE ACTION STATS ============
  const moduleActions = useMemo(() => {
    const now = new Date();
    const todayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate());
    const weekAgo = new Date(todayStart);
    weekAgo.setDate(weekAgo.getDate() - 7);

    // Messages - actionable categories
    const unlabeledMessages = messages.filter(m => !m.scopeIds || m.scopeIds.length === 0).length;
    const unreadMessages = messages.filter(m => m.unread).length;
    const unansweredEmails = messages.filter(m => 
      m.unread && 
      (m.source === 'email' || m.source === 'gmail' || m.source === 'outlook')
    ).length;
    // Mock: emails with drafts ready to review
    const draftsToReview = Math.min(2, Math.floor(unansweredEmails / 2));
    // Mock: emails to write based on tasks that mention "email" or "send"
    const emailTasks = tasks.filter(t => 
      !t.completed && 
      (t.title.toLowerCase().includes('email') || 
       t.title.toLowerCase().includes('send') ||
       t.title.toLowerCase().includes('reply') ||
       t.title.toLowerCase().includes('respond'))
    ).length;

    // Tasks
    const incompleteTasks = tasks.filter(t => !t.completed).length;
    const overdueTasks = tasks.filter(t => !t.completed && t.dueDate && new Date(t.dueDate) < todayStart).length;
    const unscheduledTasks = tasks.filter(t => !t.completed && !taskBlocks.some(tb => tb.taskId === t.id)).length;

    // Notes
    const totalNotes = notes.length;
    const recentNotes = notes.filter(n => n.updatedAt && new Date(n.updatedAt) > weekAgo).length;
    // Mock: notes that might have action items
    const notesWithActions = Math.min(3, Math.floor(recentNotes / 2));

    // Spheres & Scopes
    const totalSpheres = spheres.length;
    const totalScopes = scopes.length;

    return {
      messages: {
        unlabeled: unlabeledMessages,
        unanswered: unansweredEmails,
        draftsToReview,
        toWrite: emailTasks,
        total: messages.length,
      },
      tasks: {
        incomplete: incompleteTasks,
        overdue: overdueTasks,
        unscheduled: unscheduledTasks,
      },
      notes: {
        total: totalNotes,
        recent: recentNotes,
        withActions: notesWithActions,
      },
      spheres: {
        spheres: totalSpheres,
        scopes: totalScopes,
      },
    };
  }, [tasks, messages, notes, spheres, scopes, taskBlocks]);

  // Handle AI quick actions
  const handleQuickAction = async (actionType, moduleType) => {
    setActionLoading(prev => ({ ...prev, [actionType]: true }));
    
    // Simulate AI processing
    await new Promise(resolve => setTimeout(resolve, 1500));
    
    console.log(`AI Action: ${actionType} for ${moduleType}`);
    // TODO: Implement actual AI actions
    
    setActionLoading(prev => ({ ...prev, [actionType]: false }));
  };

  // Status badge component
  const StatusBadge = ({ status }) => {
    const colors = { ok: '#10b981', error: '#ef4444', partial: '#f59e0b' };
    return (
      <span 
        className="status-dot" 
        style={{ background: colors[status] || '#9ca3af' }}
        title={status}
      />
    );
  };

  // Simple KPI row component
  const KpiRow = ({ value, label, isAlert, hasAiAction, hasManualAction, action, loading }) => {
    if (value === 0) return null;
    
    return (
      <div 
        className={`kpi-row ${isAlert ? 'alert' : ''} ${(hasAiAction || hasManualAction) ? 'actionable' : ''}`}
        onClick={action}
      >
        <span className="kpi-row-value">{value}</span>
        <span className="kpi-row-label">{label}</span>
        {loading ? (
          <div className="spinner-border spinner-border-sm kpi-row-icon"></div>
        ) : hasAiAction ? (
          <i className="bi bi-stars kpi-row-icon ai"></i>
        ) : hasManualAction ? (
          <i className="bi bi-arrow-right kpi-row-icon manual"></i>
        ) : null}
      </div>
    );
  };

  // AI Suggestion row component - for generative/reflective actions
  const AiSuggestion = ({ icon, label, action, loading }) => (
    <div 
      className={`ai-suggestion ${loading ? 'loading' : ''}`}
      onClick={action}
    >
      {loading ? (
        <div className="spinner-border spinner-border-sm ai-suggestion-icon"></div>
      ) : (
        <i className={`bi ${icon} ai-suggestion-icon`}></i>
      )}
      <span className="ai-suggestion-label">{label}</span>
      <i className="bi bi-stars ai-suggestion-ai"></i>
    </div>
  );

  return (
    <div className="home-dashboard">
      {/* Top Row: Calendar + Decisions */}
      <div className="dashboard-row top-row">
        {/* Calendar Tile - 2/3 width */}
        <div className="tile dashboard-tile calendar-widget">
          <div className="tile-header">
            <div className="widget-title">
              <span className="tile-title">Calendar</span>
              <span className="widget-subtitle">{weekRangeStr}</span>
            </div>
            <div className="widget-actions">
              <ButtonGroup size="sm">
                <Button variant="outline-secondary" size="sm" onClick={() => navigateWeek(-1)}>
                  <i className="bi bi-chevron-left"></i>
                </Button>
                <Button variant="outline-secondary" size="sm" onClick={goToToday}>
                  Today
                </Button>
                <Button variant="outline-secondary" size="sm" onClick={() => navigateWeek(1)}>
                  <i className="bi bi-chevron-right"></i>
                </Button>
              </ButtonGroup>
              <Link to="/calendar" className="widget-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
          </div>
          <div className="tile-body calendar-widget-body">
            <div className="calendar-week-wrapper compact">
              <div className="time-labels">
                <div className="time-labels-header"></div>
                <div className="time-labels-body">
                  {Array.from({ length: endHour - startHour + 1 }, (_, i) => startHour + i).map(hour => (
                    <div key={hour} className="time-label" style={{ height: `${hourHeight}px` }}>
                      {hour === 0 ? '12a' : hour === 12 ? '12p' : hour < 12 ? `${hour}a` : `${hour - 12}p`}
                    </div>
                  ))}
                </div>
              </div>
              <div className="week-grid">
                {weekDates.map(date => (
                  <DayColumn
                    key={date.toISOString()}
                    date={date}
                    items={getItemsForDate(date)}
                    buckets={bucketsForCalendar}
                    isToday={isToday(date)}
                    startHour={startHour}
                    endHour={endHour}
                    hourHeight={hourHeight}
                    onItemClick={() => {}}
                  />
                ))}
              </div>
            </div>
          </div>
        </div>

        {/* Decisions Tile - 1/3 width */}
        <div className="tile dashboard-tile decisions-home-widget">
          <div className="tile-header">
            <div className="widget-title">
              <span className="tile-title">Decisions</span>
              <span className="widget-count">{decisions.length}</span>
            </div>
            <Link to="/decisions" className="widget-link">
              <i className="bi bi-arrow-up-right"></i>
            </Link>
          </div>
          <div className="tile-body decisions-home-body">
            {decisions.length === 0 ? (
              <div className="widget-empty">
                <i className="bi bi-check-circle"></i>
                <span>All caught up!</span>
              </div>
            ) : (
              <div className="decisions-home-list">
                {decisions.map(decision => {
                  const scopeColor = decision.scope 
                    ? (getScopeColor ? getScopeColor(decision.scope) : decision.scope.color) 
                    : null;
                  
                  return (
                    <div 
                      key={decision.id} 
                      className={`decision-home-row decision-${decision.type}`}
                      style={scopeColor ? { '--decision-scope-color': scopeColor } : undefined}
                    >
                      <div className={`decision-home-icon decision-${decision.type}`}>
                        <i className={`bi ${decision.icon}`}></i>
                      </div>
                      <div className="decision-home-content">
                        <span className="decision-home-question">{decision.question}</span>
                        <span className="decision-home-detail">{decision.detail}</span>
                      </div>
                      <div className="decision-home-actions">
                        <button 
                          className="decision-home-btn yes"
                          onClick={() => handleDecision(decision.id, true)}
                        >
                          <i className="bi bi-check"></i>
                        </button>
                        <button 
                          className="decision-home-btn no"
                          onClick={() => handleDecision(decision.id, false)}
                        >
                          <i className="bi bi-x"></i>
                        </button>
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>
      </div>

      {/* Bottom Row: Module Cards */}
      <div className="dashboard-row bottom-row">
        <div className="module-cards-row">
          
          {/* Messages Card */}
          <div className="module-card">
            <div className="module-card-header">
              <div className="module-card-icon messages">
                <i className="bi bi-envelope"></i>
              </div>
              <span className="module-card-title">Messages</span>
              <Link to="/messages" className="module-card-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
            <div className="module-card-body">
              <KpiRow 
                value={moduleActions.messages.unlabeled}
                label="unlabeled"
                isAlert
                hasAiAction
                action={() => handleQuickAction('labelEmails', 'messages')}
                loading={actionLoading.labelEmails}
              />
              <KpiRow 
                value={moduleActions.messages.unanswered}
                label="unanswered"
                isAlert
                hasAiAction
                action={() => handleQuickAction('draftReplies', 'messages')}
                loading={actionLoading.draftReplies}
              />
              <KpiRow 
                value={moduleActions.messages.draftsToReview}
                label="to review"
                hasManualAction
                action={() => handleQuickAction('reviewDrafts', 'messages')}
                loading={actionLoading.reviewDrafts}
              />
              <KpiRow 
                value={moduleActions.messages.toWrite}
                label="to write"
                hasAiAction
                action={() => handleQuickAction('writeEmails', 'messages')}
                loading={actionLoading.writeEmails}
              />
              {moduleActions.messages.unlabeled === 0 && 
               moduleActions.messages.unanswered === 0 && 
               moduleActions.messages.draftsToReview === 0 && 
               moduleActions.messages.toWrite === 0 && (
                <div className="module-card-empty">
                  <i className="bi bi-check-circle"></i>
                  <span>All clear</span>
                </div>
              )}
              <div className="module-card-divider"></div>
              <AiSuggestion 
                icon="bi-chat-square-text"
                label="Summarize inbox"
                action={() => handleQuickAction('summarizeInbox', 'messages')}
                loading={actionLoading.summarizeInbox}
              />
            </div>
          </div>

          {/* Tasks Card */}
          <div className="module-card">
            <div className="module-card-header">
              <div className="module-card-icon tasks">
                <i className="bi bi-check2-square"></i>
              </div>
              <span className="module-card-title">Tasks</span>
              <Link to="/tasks" className="module-card-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
            <div className="module-card-body">
              <KpiRow 
                value={moduleActions.tasks.overdue}
                label="overdue"
                isAlert
                hasAiAction
                action={() => handleQuickAction('rescheduleTasks', 'tasks')}
                loading={actionLoading.rescheduleTasks}
              />
              <KpiRow 
                value={moduleActions.tasks.unscheduled}
                label="unscheduled"
                hasAiAction
                action={() => handleQuickAction('scheduleTasks', 'tasks')}
                loading={actionLoading.scheduleTasks}
              />
              <KpiRow 
                value={moduleActions.tasks.incomplete}
                label="open"
              />
              <div className="module-card-divider"></div>
              <AiSuggestion 
                icon="bi-lightbulb"
                label="Brainstorm tasks"
                action={() => handleQuickAction('brainstormTasks', 'tasks')}
                loading={actionLoading.brainstormTasks}
              />
            </div>
          </div>

          {/* Notes Card */}
          <div className="module-card">
            <div className="module-card-header">
              <div className="module-card-icon notes">
                <i className="bi bi-journal-text"></i>
              </div>
              <span className="module-card-title">Notes</span>
              <Link to="/zettelkasten" className="module-card-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
            <div className="module-card-body">
              <KpiRow 
                value={moduleActions.notes.withActions}
                label="with actions"
                hasAiAction
                action={() => handleQuickAction('extractActions', 'notes')}
                loading={actionLoading.extractActions}
              />
              <KpiRow 
                value={moduleActions.notes.recent}
                label="this week"
              />
              <KpiRow 
                value={moduleActions.notes.total}
                label="total"
              />
              <div className="module-card-divider"></div>
              <AiSuggestion 
                icon="bi-journal-richtext"
                label="Reflect on notes"
                action={() => handleQuickAction('reflectNotes', 'notes')}
                loading={actionLoading.reflectNotes}
              />
            </div>
          </div>

          {/* Spheres Card */}
          <div className="module-card">
            <div className="module-card-header">
              <div className="module-card-icon spheres">
                <i className="bi bi-collection"></i>
              </div>
              <span className="module-card-title">Spheres</span>
              <Link to="/spheres" className="module-card-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
            <div className="module-card-body">
              <KpiRow 
                value={moduleActions.spheres.spheres}
                label="spheres"
              />
              <KpiRow 
                value={moduleActions.spheres.scopes}
                label="scopes"
              />
              <div className="module-card-divider"></div>
              <AiSuggestion 
                icon="bi-search"
                label="New scope needed?"
                action={() => handleQuickAction('investigateScope', 'spheres')}
                loading={actionLoading.investigateScope}
              />
            </div>
          </div>

          {/* Context Card */}
          <div className="module-card">
            <div className="module-card-header">
              <div className="module-card-icon context">
                <i className="bi bi-layers"></i>
              </div>
              <span className="module-card-title">Context</span>
              <Link to="/context" className="module-card-link">
                <i className="bi bi-arrow-up-right"></i>
              </Link>
            </div>
            <div className="module-card-body">
              <KpiRow 
                value={moduleActions.notes.total}
                label="items"
              />
              <div className="module-card-divider"></div>
              <AiSuggestion 
                icon="bi-diagram-3"
                label="Find connections"
                action={() => handleQuickAction('findConnections', 'context')}
                loading={actionLoading.findConnections}
              />
            </div>
          </div>

        </div>
      </div>
    </div>
  );
};

export default HomePage;
