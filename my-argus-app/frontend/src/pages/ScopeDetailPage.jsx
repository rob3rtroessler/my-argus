import React, { useState, useEffect, useMemo } from 'react';
import { useParams, useOutletContext, Link } from 'react-router-dom';
import { Form } from 'react-bootstrap';
import { scopeApiService, sphereApiService } from '@/services/sphereApiService';
import { tasksApi } from '@/services/api';
import { 
  eventService, 
  zettelService, 
  messageService,
  contextService,
} from '@/services/storage';
import TileLoader from '@/components/ui/TileLoader';

/**
 * ScopeDetailPage
 * 
 * Full-screen context dashboard for a scope with:
 * - Decisions panel (AI-suggested yes/no actions)
 * - 4 context tiles: Calendar, Tasks, Notes, Messages
 */
const ScopeDetailPage = () => {
  const { scopeId } = useParams();
  const { getScopeColor } = useOutletContext() || {};
  
  const [scope, setScope] = useState(null);
  const [sphere, setSphere] = useState(null);
  const [events, setEvents] = useState([]);
  const [tasks, setTasks] = useState([]);
  const [zettel, setZettel] = useState([]);
  const [messages, setMessages] = useState([]);
  const [contextItems, setContextItems] = useState([]);
  
  // Track dismissed decisions
  const [dismissedDecisions, setDismissedDecisions] = useState([]);

  const [loading, setLoading] = useState(true);

  useEffect(() => {
    loadData();
  }, [scopeId]);

  const loadData = async () => {
    setLoading(true);
    try {
      // Fetch scope from API
      const scopeData = await scopeApiService.getById(scopeId);
      setScope(scopeData);
      
      if (scopeData) {
        // Fetch sphere from API
        const sphereData = await sphereApiService.getById(scopeData.sphereId);
        setSphere(sphereData);
        
        // Fetch tasks from API
        try {
          const tasksData = await tasksApi.getAll({ scope_id: scopeId });
          // Transform API tasks to expected format
          const transformedTasks = tasksData.map(t => ({
            id: t.id || t.taskId,
            title: t.title,
            description: t.description,
            completed: t.status === 'completed',
            status: t.status,
            priority: t.priority || 'medium',
            dueDate: t.dueDate,
            scopeId: t.scopeId,
            sphereId: t.sphereId,
          }));
          setTasks(transformedTasks);
        } catch (err) {
          console.error('Failed to load tasks:', err);
          setTasks([]);
        }
        
        // These still use localStorage for now
        setEvents(eventService.getByScope(scopeId));
        setZettel(zettelService.getByScope(scopeId));
        setMessages(messageService.getByScope(scopeId));
        
        // Get context items for this scope + global items
        const scopeContext = contextService.getByScope(scopeId);
        const globalContext = contextService.getGlobal();
        setContextItems([...scopeContext, ...globalContext].filter(c => c.isActive !== false));
      }
    } catch (error) {
      console.error('Failed to load scope:', error);
      setScope(null);
    } finally {
      setLoading(false);
    }
  };

  const handleToggleTask = async (taskId) => {
    const task = tasks.find(t => t.id === taskId);
    if (task) {
      try {
        const newStatus = task.completed ? 'todo' : 'completed';
        await tasksApi.update(taskId, { status: newStatus });
        loadData();
      } catch (error) {
        console.error('Failed to update task:', error);
      }
    }
  };

  // All hooks before conditional returns
  const scopeColor = useMemo(() => {
    if (!scope) return '#6366f1';
    return getScopeColor ? getScopeColor(scope) : scope.color || sphere?.color || '#6366f1';
  }, [scope, sphere, getScopeColor]);

  const sortedEvents = useMemo(() => {
    return [...events].sort((a, b) => new Date(a.start) - new Date(b.start));
  }, [events]);

  const sortedTasks = useMemo(() => {
    return [...tasks].sort((a, b) => {
      if (a.completed !== b.completed) return a.completed ? 1 : -1;
      const priorityOrder = { high: 0, medium: 1, low: 2 };
      return priorityOrder[a.priority] - priorityOrder[b.priority];
    });
  }, [tasks]);

  const sortedNotes = useMemo(() => {
    return [...zettel].sort((a, b) => new Date(b.updatedAt) - new Date(a.updatedAt));
  }, [zettel]);

  const sortedMessages = useMemo(() => {
    return [...messages].sort((a, b) => new Date(b.timestamp) - new Date(a.timestamp));
  }, [messages]);

  const { upcomingEvents, pastEvents } = useMemo(() => {
    const now = new Date();
    return {
      upcomingEvents: sortedEvents.filter(e => new Date(e.start) > now),
      pastEvents: sortedEvents.filter(e => new Date(e.start) <= now),
    };
  }, [sortedEvents]);

  // Generate AI-style decisions based on context
  const decisions = useMemo(() => {
    const items = [];
    
    // High priority tasks without scheduled time
    const unscheduledHighPriority = tasks.filter(t => !t.completed && t.priority === 'high');
    if (unscheduledHighPriority.length > 0) {
      items.push({
        id: 'schedule-tasks',
        type: 'schedule',
        icon: 'bi-calendar-plus',
        question: `Schedule time blocks for ${unscheduledHighPriority.length} high-priority task${unscheduledHighPriority.length > 1 ? 's' : ''}?`,
        detail: unscheduledHighPriority.map(t => t.title).join(', '),
        action: 'I can find open slots in your calendar this week.',
      });
    }

    // Upcoming events that might need prep
    const soonEvents = upcomingEvents.filter(e => {
      const hoursUntil = (new Date(e.start) - new Date()) / (1000 * 60 * 60);
      return hoursUntil < 48 && hoursUntil > 0;
    });
    soonEvents.forEach(event => {
      items.push({
        id: `prep-${event.id}`,
        type: 'prepare',
        icon: 'bi-journal-check',
        question: `Prepare notes for "${event.title}"?`,
        detail: `Scheduled for ${new Date(event.start).toLocaleDateString('en-US', { weekday: 'short', hour: 'numeric', minute: '2-digit' })}`,
        action: 'I can create a prep note with agenda items.',
      });
    });

    // Messages that might need replies
    messages.slice(0, 2).forEach(msg => {
      items.push({
        id: `reply-${msg.id}`,
        type: 'reply',
        icon: 'bi-reply',
        question: `Draft a reply to ${msg.from}?`,
        detail: msg.subject || '(No subject)',
        action: 'I can suggest a response based on context.',
      });
    });

    // Overdue tasks
    const overdueTasks = tasks.filter(t => {
      if (t.completed || !t.dueDate) return false;
      return new Date(t.dueDate) < new Date();
    });
    if (overdueTasks.length > 0) {
      items.push({
        id: 'reschedule-overdue',
        type: 'reschedule',
        icon: 'bi-arrow-clockwise',
        question: `Reschedule ${overdueTasks.length} overdue task${overdueTasks.length > 1 ? 's' : ''}?`,
        detail: overdueTasks.map(t => t.title).join(', '),
        action: 'I can set new due dates based on your availability.',
      });
    }

    // Recent notes that might have action items
    const recentNotes = zettel.filter(z => {
      const daysSince = (new Date() - new Date(z.updatedAt)) / (1000 * 60 * 60 * 24);
      return daysSince < 3;
    });
    if (recentNotes.length > 0) {
      items.push({
        id: 'extract-actions',
        type: 'extract',
        icon: 'bi-list-task',
        question: 'Extract action items from recent notes?',
        detail: `${recentNotes.length} note${recentNotes.length > 1 ? 's' : ''} updated recently`,
        action: 'I can scan for tasks and add them to your list.',
      });
    }

    return items.filter(d => !dismissedDecisions.includes(d.id));
  }, [tasks, upcomingEvents, messages, zettel, dismissedDecisions]);

  // Group context items by type for display (must be before conditional return)
  const contextByType = useMemo(() => {
    const grouped = { principle: [], goal: [], style: [], reasoning: [], reference: [] };
    contextItems.forEach(item => {
      if (grouped[item.type]) grouped[item.type].push(item);
    });
    return grouped;
  }, [contextItems]);

  const handleDecision = (decisionId, approved) => {
    // For now, just dismiss. In the future, this would trigger AI actions.
    console.log(`Decision ${decisionId}: ${approved ? 'Approved' : 'Declined'}`);
    setDismissedDecisions(prev => [...prev, decisionId]);
  };

  if (loading) {
    return (
      <div className="scope-dashboard">
        <TileLoader text="Loading scope..." size="lg" />
      </div>
    );
  }

  if (!scope) {
    return (
      <div className="scope-dashboard">
        <div className="scope-not-found">
          <i className="bi bi-eye-slash"></i>
          <p>Scope not found</p>
          <Link to="/spheres">Back to Spheres</Link>
        </div>
      </div>
    );
  }

  const formatEventTime = (start) => {
    const startDate = new Date(start);
    const timeStr = startDate.toLocaleTimeString('en-US', { hour: 'numeric', minute: '2-digit' });
    const dateStr = startDate.toLocaleDateString('en-US', { weekday: 'short', month: 'short', day: 'numeric' });
    return { time: timeStr, date: dateStr };
  };

  const contextTypeLabels = {
    principle: { label: 'Principles', icon: 'bi-heart', color: '#ec4899' },
    goal: { label: 'Goals', icon: 'bi-trophy', color: '#f59e0b' },
    style: { label: 'Style', icon: 'bi-chat-quote', color: '#6366f1' },
    reasoning: { label: 'Reasoning', icon: 'bi-lightbulb', color: '#10b981' },
    reference: { label: 'References', icon: 'bi-bookmark', color: '#8b5cf6' },
  };

  return (
    <div className="scope-dashboard" style={{ '--scope-color': scopeColor }}>
      {/* 6-tile grid */}
      <div className="scope-tiles">
        {/* Row 1: Decisions, Calendar, Tasks */}
        
        {/* Decisions Tile */}
        <div className="tile scope-tile" id="decisions-tile">
          <div className="tile-header">
            <span className="tile-title">Decisions</span>
            {decisions.length > 0 && <span className="tile-count">{decisions.length}</span>}
          </div>
          <div className="tile-body">
            {decisions.length === 0 ? (
              <div className="tile-empty">
                <i className="bi bi-check-circle"></i>
                <span>All caught up!</span>
                <p>No pending decisions</p>
              </div>
            ) : (
              <div className="tile-list decisions-list">
                {decisions.map((decision, index) => (
                  <div key={decision.id || `decision-${index}`} className={`decision-card decision-${decision.type}`}>
                    <div className="decision-icon">
                      <i className={decision.icon}></i>
                    </div>
                    <div className="decision-body">
                      <div className="decision-question">{decision.question}</div>
                      <div className="decision-detail">{decision.detail}</div>
                      <div className="decision-action">{decision.action}</div>
                    </div>
                    <div className="decision-buttons">
                      <button 
                        className="decision-btn yes"
                        onClick={() => handleDecision(decision.id, true)}
                        title="Yes"
                      >
                        <i className="bi bi-check-lg"></i>
                      </button>
                      <button 
                        className="decision-btn no"
                        onClick={() => handleDecision(decision.id, false)}
                        title="No"
                      >
                        <i className="bi bi-x-lg"></i>
                      </button>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>

        {/* Calendar Tile */}
        <div className="tile scope-tile" id="calendar-tile">
          <div className="tile-header">
            <span className="tile-title">Calendar</span>
            <span className="tile-count">{events.length}</span>
          </div>
          <div className="tile-body">
            {events.length === 0 ? (
              <div className="tile-empty">
                <span>No events</span>
              </div>
            ) : (
              <div className="tile-list">
                {upcomingEvents.length > 0 && (
                  <>
                    <div className="tile-section-label">Upcoming</div>
                    {upcomingEvents.slice(0, 5).map((event, index) => {
                      const { time, date } = formatEventTime(event.start);
                      return (
                        <div key={event.id || `upcoming-${index}`} className="tile-item event-item">
                          <div className="event-dot"></div>
                          <div className="event-info">
                            <span className="event-title">{event.title}</span>
                            <span className="event-meta">{date} · {time}</span>
                          </div>
                        </div>
                      );
                    })}
                  </>
                )}
                {pastEvents.length > 0 && (
                  <>
                    <div className="tile-section-label muted">Past</div>
                    {pastEvents.slice(-3).reverse().map((event, index) => {
                      const { date } = formatEventTime(event.start);
                      return (
                        <div key={event.id || `past-${index}`} className="tile-item event-item past">
                          <div className="event-dot"></div>
                          <div className="event-info">
                            <span className="event-title">{event.title}</span>
                            <span className="event-meta">{date}</span>
                          </div>
                        </div>
                      );
                    })}
                  </>
                )}
              </div>
            )}
          </div>
        </div>

        {/* Tasks Tile */}
        <div className="tile scope-tile" id="tasks-tile">
          <div className="tile-header">
            <span className="tile-title">Tasks</span>
            <span className="tile-count">{tasks.filter(t => !t.completed).length}</span>
          </div>
          <div className="tile-body">
            {tasks.length === 0 ? (
              <div className="tile-empty">
                <span>No tasks</span>
              </div>
            ) : (
              <div className="tile-list">
                {sortedTasks.map((task, index) => (
                  <div key={task.id || `task-${index}`} className={`tile-item task-item ${task.completed ? 'completed' : ''}`}>
                    <Form.Check
                      type="checkbox"
                      checked={task.completed}
                      onChange={() => handleToggleTask(task.id)}
                      className="task-check"
                    />
                    <div className="task-info">
                      <span className="task-title">{task.title}</span>
                      {task.dueDate && (
                        <span className="task-meta">
                          Due {new Date(task.dueDate).toLocaleDateString('en-US', { month: 'short', day: 'numeric' })}
                        </span>
                      )}
                    </div>
                    <div className={`task-priority ${task.priority}`}>
                      {task.priority === 'high' && '!!!'}
                      {task.priority === 'medium' && '!!'}
                      {task.priority === 'low' && '!'}
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>

        {/* Row 2: Context, Notes, Messages */}
        
        {/* Context Tile */}
        <div className="tile scope-tile" id="context-tile">
          <div className="tile-header">
            <span className="tile-title">Context</span>
            <span className="tile-count">{contextItems.length}</span>
          </div>
          <div className="tile-body">
            {contextItems.length === 0 ? (
              <div className="tile-empty">
                <i className="bi bi-compass"></i>
                <span>No context</span>
              </div>
            ) : (
              <div className="tile-list context-list">
                {Object.entries(contextByType).map(([type, items]) => {
                  if (items.length === 0) return null;
                  const typeInfo = contextTypeLabels[type];
                  return (
                    <div key={type} className="context-type-group">
                      <div className="context-type-header" style={{ color: typeInfo.color }}>
                        <i className={`bi ${typeInfo.icon}`}></i>
                        <span>{typeInfo.label}</span>
                        <span className="context-type-count">{items.length}</span>
                      </div>
                      {items.slice(0, 2).map((item, idx) => (
                        <div key={item.id || `${type}-${idx}`} className="tile-item context-item">
                          <span className="context-item-title">{item.title}</span>
                          {item.type === 'goal' && item.progress != null && (
                            <div className="context-item-progress">
                              <div 
                                className="context-item-progress-bar" 
                                style={{ width: `${item.progress}%`, background: typeInfo.color }}
                              />
                            </div>
                          )}
                        </div>
                      ))}
                      {items.length > 2 && (
                        <div className="context-type-more">+{items.length - 2} more</div>
                      )}
                    </div>
                  );
                })}
              </div>
            )}
          </div>
        </div>

        {/* Notes Tile */}
        <div className="tile scope-tile" id="notes-tile">
          <div className="tile-header">
            <span className="tile-title">Notes</span>
            <span className="tile-count">{zettel.length}</span>
          </div>
          <div className="tile-body">
            {zettel.length === 0 ? (
              <div className="tile-empty">
                <span>No notes</span>
              </div>
            ) : (
              <div className="tile-list">
                {sortedNotes.map((note, index) => (
                  <div key={note.id || `note-${index}`} className="tile-item note-item">
                    <div className="note-info">
                      <span className="note-title">{note.title}</span>
                      <span className="note-preview">
                        {note.content.substring(0, 80)}{note.content.length > 80 && '...'}
                      </span>
                    </div>
                    {note.tags?.length > 0 && (
                      <div className="note-tags">
                        {note.tags.slice(0, 2).map(tag => (
                          <span key={tag} className="note-tag">#{tag}</span>
                        ))}
                      </div>
                    )}
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>

        {/* Messages Tile */}
        <div className="tile scope-tile" id="messages-tile">
          <div className="tile-header">
            <span className="tile-title">Messages</span>
            <span className="tile-count">{messages.length}</span>
          </div>
          <div className="tile-body">
            {messages.length === 0 ? (
              <div className="tile-empty">
                <span>No messages</span>
              </div>
            ) : (
              <div className="tile-list">
                {sortedMessages.map((msg, index) => (
                  <div key={msg.id || `msg-${index}`} className="tile-item message-item">
                    <div className="message-avatar">
                      <i className="bi bi-person"></i>
                    </div>
                    <div className="message-info">
                      <div className="message-header">
                        <span className="message-from">{msg.from}</span>
                        <span className="message-time">
                          {new Date(msg.timestamp).toLocaleDateString('en-US', { month: 'short', day: 'numeric' })}
                        </span>
                      </div>
                      <span className="message-subject">{msg.subject || '(No subject)'}</span>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      </div>
    </div>
  );
};

export default ScopeDetailPage;
