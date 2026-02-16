/**
 * localStorage Service
 * 
 * CRUD operations for all Argus entities.
 * This will be replaced with API calls to Databricks later.
 * 
 * NAMESPACE:
 * - Spheres: Permanent life domains (Work, Health, Family, etc.)
 * - Scopes: Specific focuses/projects within spheres (can be closed)
 * - Goals: Objectives within scopes
 * - Zettel: Atomic notes (Zettelkasten)
 * - Events: Calendar events
 * - Tasks: To-do items
 * - TaskBlocks: Scheduled time for tasks
 * - Messages: Emails, texts, etc.
 */

const STORAGE_KEYS = {
  SPHERES: 'argus_spheres',
  SCOPES: 'argus_scopes',
  GOALS: 'argus_goals',
  CONTEXT: 'argus_context',
  ZETTEL: 'argus_zettel',
  EVENTS: 'argus_events',
  TASKS: 'argus_tasks',
  TASK_BLOCKS: 'argus_task_blocks',
  MESSAGES: 'argus_messages',
};

// ===================
// UTILITY FUNCTIONS
// ===================

const generateId = () => `${Date.now()}-${Math.random().toString(36).substr(2, 9)}`;

const getStorage = (key) => {
  try {
    const data = localStorage.getItem(key);
    return data ? JSON.parse(data) : [];
  } catch (e) {
    console.error(`Error reading ${key} from localStorage:`, e);
    return [];
  }
};

const setStorage = (key, data) => {
  try {
    localStorage.setItem(key, JSON.stringify(data));
    return true;
  } catch (e) {
    console.error(`Error writing ${key} to localStorage:`, e);
    return false;
  }
};

// ===================
// SPHERES (Life Domains - permanent)
// ===================

export const sphereService = {
  getAll: () => getStorage(STORAGE_KEYS.SPHERES),
  
  getById: (id) => {
    const spheres = getStorage(STORAGE_KEYS.SPHERES);
    return spheres.find(s => s.id === id) || null;
  },
  
  create: (sphere) => {
    const spheres = getStorage(STORAGE_KEYS.SPHERES);
    const newSphere = {
      id: generateId(),
      name: sphere.name || 'New Sphere',
      description: sphere.description || '',
      color: sphere.color || '#6366f1',
      icon: sphere.icon || 'bi-circle',
      order: sphere.order ?? spheres.length,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    spheres.push(newSphere);
    setStorage(STORAGE_KEYS.SPHERES, spheres);
    return newSphere;
  },
  
  update: (id, updates) => {
    const spheres = getStorage(STORAGE_KEYS.SPHERES);
    const index = spheres.findIndex(s => s.id === id);
    if (index === -1) return null;
    
    spheres[index] = {
      ...spheres[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.SPHERES, spheres);
    return spheres[index];
  },
  
  delete: (id) => {
    const spheres = getStorage(STORAGE_KEYS.SPHERES);
    const filtered = spheres.filter(s => s.id !== id);
    setStorage(STORAGE_KEYS.SPHERES, filtered);
    // Also delete all scopes in this sphere
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    const filteredScopes = scopes.filter(sc => sc.sphereId !== id);
    setStorage(STORAGE_KEYS.SCOPES, filteredScopes);
    return true;
  },
  
  // Get all scopes for a sphere
  getScopes: (sphereId) => {
    return scopeService.getBySphere(sphereId);
  },
};

// ===================
// SCOPES (Focuses/Projects - can be closed)
// ===================

export const scopeService = {
  getAll: () => getStorage(STORAGE_KEYS.SCOPES),
  
  getById: (id) => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    return scopes.find(s => s.id === id) || null;
  },
  
  getBySphere: (sphereId) => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    return scopes.filter(s => s.sphereId === sphereId);
  },
  
  getActive: () => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    return scopes.filter(s => s.status === 'active');
  },
  
  create: (scope) => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    const newScope = {
      id: generateId(),
      sphereId: scope.sphereId,
      name: scope.name || 'New Scope',
      description: scope.description || '',
      color: scope.color || null, // null = inherit from sphere
      keywords: scope.keywords || [],
      status: scope.status || 'active', // active, completed, archived
      sharedWith: scope.sharedWith || [],
      ownerId: 'me',
      startDate: scope.startDate || new Date().toISOString(),
      endDate: scope.endDate || null,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    scopes.push(newScope);
    setStorage(STORAGE_KEYS.SCOPES, scopes);
    return newScope;
  },
  
  update: (id, updates) => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    const index = scopes.findIndex(s => s.id === id);
    if (index === -1) return null;
    
    scopes[index] = {
      ...scopes[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.SCOPES, scopes);
    return scopes[index];
  },
  
  delete: (id) => {
    const scopes = getStorage(STORAGE_KEYS.SCOPES);
    const filtered = scopes.filter(s => s.id !== id);
    setStorage(STORAGE_KEYS.SCOPES, filtered);
    return true;
  },
  
  // Close/complete a scope
  close: (id, status = 'completed') => {
    return scopeService.update(id, {
      status,
      endDate: new Date().toISOString(),
    });
  },
  
  // Reopen a scope
  reopen: (id) => {
    return scopeService.update(id, {
      status: 'active',
      endDate: null,
    });
  },
  
  // Get the effective color (own or inherited from sphere)
  getColor: (scope) => {
    if (scope.color) return scope.color;
    const sphere = sphereService.getById(scope.sphereId);
    return sphere?.color || '#6366f1';
  },
  
  // Get all context for a scope
  getContext: (scopeId) => {
    const goals = goalService.getByScope(scopeId);
    const zettel = zettelService.getByScope(scopeId);
    const events = eventService.getByScope(scopeId);
    const tasks = taskService.getByScope(scopeId);
    const messages = messageService.getByScope(scopeId);
    
    return { goals, zettel, events, tasks, messages };
  },
};

// ===================
// GOALS
// ===================

export const goalService = {
  getAll: () => getStorage(STORAGE_KEYS.GOALS),
  
  getById: (id) => {
    const goals = getStorage(STORAGE_KEYS.GOALS);
    return goals.find(g => g.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const goals = getStorage(STORAGE_KEYS.GOALS);
    return goals.filter(g => g.scopeId === scopeId);
  },
  
  create: (goal) => {
    const goals = getStorage(STORAGE_KEYS.GOALS);
    const newGoal = {
      id: generateId(),
      scopeId: goal.scopeId,
      title: goal.title || 'New Goal',
      description: goal.description || '',
      targetDate: goal.targetDate || null,
      status: goal.status || 'active',
      progress: goal.progress || 0,
      linkedZettelIds: [],
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    goals.push(newGoal);
    setStorage(STORAGE_KEYS.GOALS, goals);
    return newGoal;
  },
  
  update: (id, updates) => {
    const goals = getStorage(STORAGE_KEYS.GOALS);
    const index = goals.findIndex(g => g.id === id);
    if (index === -1) return null;
    
    goals[index] = {
      ...goals[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.GOALS, goals);
    return goals[index];
  },
  
  delete: (id) => {
    const goals = getStorage(STORAGE_KEYS.GOALS);
    const filtered = goals.filter(g => g.id !== id);
    setStorage(STORAGE_KEYS.GOALS, filtered);
    return true;
  },
};

// ===================
// CONTEXT
// ===================
// Context items represent guiding principles, goals, styles, reasoning patterns, and references
// Types: 'principle', 'goal', 'style', 'reasoning', 'reference'

export const contextService = {
  getAll: () => getStorage(STORAGE_KEYS.CONTEXT),
  
  getById: (id) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    return items.find(c => c.id === id) || null;
  },
  
  getByType: (type) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    return items.filter(c => c.type === type);
  },
  
  getByScope: (scopeId) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    return items.filter(c => c.scopeIds && c.scopeIds.includes(scopeId));
  },
  
  getGlobal: () => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    return items.filter(c => !c.scopeIds || c.scopeIds.length === 0);
  },
  
  getActive: () => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    return items.filter(c => c.isActive !== false);
  },
  
  create: (item) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    const newItem = {
      id: generateId(),
      type: item.type || 'principle', // principle, goal, style, reasoning, reference
      title: item.title || 'New Context',
      content: item.content || '',
      scopeIds: item.scopeIds || [], // empty = global
      priority: item.priority ?? items.filter(c => c.type === item.type).length,
      isActive: item.isActive !== false,
      // Goal-specific fields
      targetDate: item.targetDate || null,
      progress: item.progress ?? null,
      // Style-specific fields
      examples: item.examples || [], // example phrases/patterns
      // Reference-specific
      source: item.source || null,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    items.push(newItem);
    setStorage(STORAGE_KEYS.CONTEXT, items);
    return newItem;
  },
  
  update: (id, updates) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    const index = items.findIndex(c => c.id === id);
    if (index === -1) return null;
    
    items[index] = {
      ...items[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.CONTEXT, items);
    return items[index];
  },
  
  delete: (id) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    const filtered = items.filter(c => c.id !== id);
    setStorage(STORAGE_KEYS.CONTEXT, filtered);
    return true;
  },
  
  reorder: (type, orderedIds) => {
    const items = getStorage(STORAGE_KEYS.CONTEXT);
    orderedIds.forEach((id, index) => {
      const item = items.find(c => c.id === id);
      if (item) item.priority = index;
    });
    setStorage(STORAGE_KEYS.CONTEXT, items);
    return true;
  },
};

// ===================
// ZETTEL (Notes)
// ===================

export const zettelService = {
  getAll: () => getStorage(STORAGE_KEYS.ZETTEL),
  
  getById: (id) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    return zettel.find(z => z.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    return zettel.filter(z => z.scopeIds && z.scopeIds.includes(scopeId));
  },
  
  getByTag: (tag) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    return zettel.filter(z => z.tags && z.tags.includes(tag));
  },
  
  search: (query) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    const lowerQuery = query.toLowerCase();
    return zettel.filter(z => 
      z.title.toLowerCase().includes(lowerQuery) ||
      z.content.toLowerCase().includes(lowerQuery) ||
      (z.tags && z.tags.some(t => t.toLowerCase().includes(lowerQuery)))
    );
  },
  
  create: (note) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    const newZettel = {
      id: generateId(),
      title: note.title || 'Untitled Note',
      content: note.content || '',
      scopeIds: note.scopeIds || [],
      linkedZettelIds: note.linkedZettelIds || [],
      linkedGoalIds: note.linkedGoalIds || [],
      linkedEventIds: note.linkedEventIds || [],
      tags: note.tags || [],
      source: note.source || null,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    zettel.push(newZettel);
    setStorage(STORAGE_KEYS.ZETTEL, zettel);
    return newZettel;
  },
  
  update: (id, updates) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    const index = zettel.findIndex(z => z.id === id);
    if (index === -1) return null;
    
    zettel[index] = {
      ...zettel[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.ZETTEL, zettel);
    return zettel[index];
  },
  
  delete: (id) => {
    const zettel = getStorage(STORAGE_KEYS.ZETTEL);
    const filtered = zettel.filter(z => z.id !== id);
    setStorage(STORAGE_KEYS.ZETTEL, filtered);
    
    // Also remove links from other zettel
    filtered.forEach(z => {
      if (z.linkedZettelIds && z.linkedZettelIds.includes(id)) {
        z.linkedZettelIds = z.linkedZettelIds.filter(lid => lid !== id);
      }
    });
    setStorage(STORAGE_KEYS.ZETTEL, filtered);
    return true;
  },
  
  // Link two zettel together (bidirectional)
  link: (id1, id2) => {
    const z1 = zettelService.getById(id1);
    const z2 = zettelService.getById(id2);
    if (!z1 || !z2) return false;
    
    if (!z1.linkedZettelIds.includes(id2)) {
      zettelService.update(id1, {
        linkedZettelIds: [...z1.linkedZettelIds, id2]
      });
    }
    if (!z2.linkedZettelIds.includes(id1)) {
      zettelService.update(id2, {
        linkedZettelIds: [...z2.linkedZettelIds, id1]
      });
    }
    return true;
  },
  
  // Unlink two zettel
  unlink: (id1, id2) => {
    const z1 = zettelService.getById(id1);
    const z2 = zettelService.getById(id2);
    if (!z1 || !z2) return false;
    
    zettelService.update(id1, {
      linkedZettelIds: z1.linkedZettelIds.filter(id => id !== id2)
    });
    zettelService.update(id2, {
      linkedZettelIds: z2.linkedZettelIds.filter(id => id !== id1)
    });
    return true;
  },
  
  // Add zettel to a scope
  addToScope: (zettelId, scopeId) => {
    const z = zettelService.getById(zettelId);
    if (!z) return false;
    
    if (!z.scopeIds.includes(scopeId)) {
      zettelService.update(zettelId, {
        scopeIds: [...z.scopeIds, scopeId]
      });
    }
    return true;
  },
  
  // Remove zettel from a scope
  removeFromScope: (zettelId, scopeId) => {
    const z = zettelService.getById(zettelId);
    if (!z) return false;
    
    zettelService.update(zettelId, {
      scopeIds: z.scopeIds.filter(id => id !== scopeId)
    });
    return true;
  },
};

// ===================
// EVENTS (Calendar)
// ===================

export const eventService = {
  getAll: () => getStorage(STORAGE_KEYS.EVENTS),
  
  getById: (id) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    return events.find(e => e.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    return events.filter(e => e.scopeId === scopeId);
  },
  
  getByDateRange: (start, end) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    return events.filter(e => {
      const eventStart = new Date(e.start);
      return eventStart >= start && eventStart <= end;
    });
  },
  
  create: (event) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    const newEvent = {
      id: generateId(),
      scopeId: event.scopeId,
      title: event.title || 'New Event',
      start: event.start,
      end: event.end,
      location: event.location || '',
      description: event.description || '',
      linkedZettelIds: [],
      linkedGoalIds: [],
      source: event.source || 'argus',
      externalId: event.externalId || null,
      type: 'event',
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    events.push(newEvent);
    setStorage(STORAGE_KEYS.EVENTS, events);
    return newEvent;
  },
  
  update: (id, updates) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    const index = events.findIndex(e => e.id === id);
    if (index === -1) return null;
    
    events[index] = {
      ...events[index],
      ...updates,
      updatedAt: new Date().toISOString(),
    };
    setStorage(STORAGE_KEYS.EVENTS, events);
    return events[index];
  },
  
  delete: (id) => {
    const events = getStorage(STORAGE_KEYS.EVENTS);
    const filtered = events.filter(e => e.id !== id);
    setStorage(STORAGE_KEYS.EVENTS, filtered);
    return true;
  },
};

// ===================
// TASKS
// ===================

export const taskService = {
  getAll: () => getStorage(STORAGE_KEYS.TASKS),
  
  getById: (id) => {
    const tasks = getStorage(STORAGE_KEYS.TASKS);
    return tasks.find(t => t.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const tasks = getStorage(STORAGE_KEYS.TASKS);
    return tasks.filter(t => t.scopeId === scopeId);
  },
  
  create: (task) => {
    const tasks = getStorage(STORAGE_KEYS.TASKS);
    const newTask = {
      id: generateId(),
      type: 'task',
      title: task.title || 'New Task',
      scopeId: task.scopeId,
      description: task.description || '',
      dueDate: task.dueDate || null,
      estimatedMinutes: task.estimatedMinutes || 30,
      priority: task.priority || 'medium',
      completed: task.completed || false,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    };
    tasks.push(newTask);
    setStorage(STORAGE_KEYS.TASKS, tasks);
    return newTask;
  },
  
  update: (id, updates) => {
    const tasks = getStorage(STORAGE_KEYS.TASKS);
    const index = tasks.findIndex(t => t.id === id);
    if (index === -1) return null;
    tasks[index] = { ...tasks[index], ...updates, updatedAt: new Date().toISOString() };
    setStorage(STORAGE_KEYS.TASKS, tasks);
    return tasks[index];
  },
  
  delete: (id) => {
    const tasks = getStorage(STORAGE_KEYS.TASKS);
    setStorage(STORAGE_KEYS.TASKS, tasks.filter(t => t.id !== id));
    return true;
  },
};

// ===================
// TASK BLOCKS
// ===================

export const taskBlockService = {
  getAll: () => getStorage(STORAGE_KEYS.TASK_BLOCKS),
  
  getById: (id) => {
    const blocks = getStorage(STORAGE_KEYS.TASK_BLOCKS);
    return blocks.find(b => b.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const blocks = getStorage(STORAGE_KEYS.TASK_BLOCKS);
    return blocks.filter(b => b.scopeId === scopeId);
  },
  
  create: (block) => {
    const blocks = getStorage(STORAGE_KEYS.TASK_BLOCKS);
    const newBlock = {
      id: generateId(),
      type: 'taskBlock',
      taskId: block.taskId || null,
      title: block.title || 'Time Block',
      scopeId: block.scopeId,
      start: block.start,
      end: block.end,
      createdAt: new Date().toISOString(),
    };
    blocks.push(newBlock);
    setStorage(STORAGE_KEYS.TASK_BLOCKS, blocks);
    return newBlock;
  },
  
  delete: (id) => {
    const blocks = getStorage(STORAGE_KEYS.TASK_BLOCKS);
    setStorage(STORAGE_KEYS.TASK_BLOCKS, blocks.filter(b => b.id !== id));
    return true;
  },
};

// ===================
// MESSAGES (Email/SMS)
// ===================

export const messageService = {
  getAll: () => getStorage(STORAGE_KEYS.MESSAGES),
  
  getById: (id) => {
    const messages = getStorage(STORAGE_KEYS.MESSAGES);
    return messages.find(m => m.id === id) || null;
  },
  
  getByScope: (scopeId) => {
    const messages = getStorage(STORAGE_KEYS.MESSAGES);
    return messages.filter(m => m.scopeIds && m.scopeIds.includes(scopeId));
  },
  
  create: (message) => {
    const messages = getStorage(STORAGE_KEYS.MESSAGES);
    const newMessage = {
      id: generateId(),
      scopeIds: message.scopeIds || [],
      source: message.source || message.type || 'email',
      unread: message.unread !== undefined ? message.unread : true,
      subject: message.subject || '',
      snippet: message.snippet || '',
      from: message.from || '',
      to: message.to || [],
      timestamp: message.timestamp || new Date().toISOString(),
      linkedZettelIds: [],
      linkedGoalIds: [],
      externalId: message.externalId || null,
      threadId: message.threadId || null,
      createdAt: new Date().toISOString(),
    };
    messages.push(newMessage);
    setStorage(STORAGE_KEYS.MESSAGES, messages);
    return newMessage;
  },
  
  update: (id, updates) => {
    const messages = getStorage(STORAGE_KEYS.MESSAGES);
    const index = messages.findIndex(m => m.id === id);
    if (index === -1) return null;
    
    messages[index] = {
      ...messages[index],
      ...updates,
    };
    setStorage(STORAGE_KEYS.MESSAGES, messages);
    return messages[index];
  },
  
  delete: (id) => {
    const messages = getStorage(STORAGE_KEYS.MESSAGES);
    const filtered = messages.filter(m => m.id !== id);
    setStorage(STORAGE_KEYS.MESSAGES, filtered);
    return true;
  },
  
  addToScope: (messageId, scopeId) => {
    const m = messageService.getById(messageId);
    if (!m) return false;
    
    if (!m.scopeIds.includes(scopeId)) {
      messageService.update(messageId, {
        scopeIds: [...m.scopeIds, scopeId]
      });
    }
    return true;
  },
};

// ===================
// SEED DATA (for development)
// ===================

// Helper to get dates relative to today
const getDate = (daysOffset, hours = 9, minutes = 0) => {
  const d = new Date();
  d.setDate(d.getDate() + daysOffset);
  d.setHours(hours, minutes, 0, 0);
  return d.toISOString();
};

export const seedDemoData = () => {
  // Only seed if no spheres exist
  if (sphereService.getAll().length > 0) {
    return false;
  }

  // ===============================
  // SPHERES (Life Domains)
  // ===============================
  
  const workSphere = sphereService.create({
    name: 'Work',
    description: 'Professional life, career, and job-related activities',
    color: '#6366f1',
    icon: 'bi-briefcase',
    order: 0,
  });

  const healthSphere = sphereService.create({
    name: 'Body & Health',
    description: 'Physical health, fitness, and well-being',
    color: '#10b981',
    icon: 'bi-heart-pulse',
    order: 1,
  });

  const familySphere = sphereService.create({
    name: 'Family',
    description: 'Family relationships and activities',
    color: '#ec4899',
    icon: 'bi-people',
    order: 2,
  });

  const homeSphere = sphereService.create({
    name: 'Home',
    description: 'Home management, maintenance, and living space',
    color: '#f59e0b',
    icon: 'bi-house',
    order: 3,
  });

  // ===============================
  // SCOPES (Focuses/Projects)
  // ===============================
  
  // Work Scopes
  const dayJob = scopeService.create({
    sphereId: workSphere.id,
    name: 'Day Job',
    description: 'Current employment at Company X',
    icon: 'bi-building',
    keywords: ['meeting', 'project', 'deadline', 'client'],
  });

  const q1Release = scopeService.create({
    sphereId: workSphere.id,
    name: 'Q1 Release',
    description: 'Ship the Q1 product release',
    icon: 'bi-rocket-takeoff',
    keywords: ['sprint', 'launch', 'release'],
  });

  const sideProject = scopeService.create({
    sphereId: workSphere.id,
    name: 'Argus (Side Project)',
    description: 'Building my personal OS',
    color: '#8b5cf6', // Override sphere color
    icon: 'bi-eye',
    keywords: ['argus', 'code', 'build'],
    sharedWith: ['collaborator@email.com'],
  });

  // Health Scopes
  const nutrition = scopeService.create({
    sphereId: healthSphere.id,
    name: 'Nutrition',
    description: 'Diet, meal planning, and eating habits',
    icon: 'bi-egg-fried',
    keywords: ['meal', 'diet', 'food'],
  });

  const workouts = scopeService.create({
    sphereId: healthSphere.id,
    name: 'Workouts',
    description: 'Exercise routines and gym sessions',
    icon: 'bi-activity',
    keywords: ['gym', 'run', 'exercise', 'yoga'],
  });

  const aclRecovery = scopeService.create({
    sphereId: healthSphere.id,
    name: 'ACL Recovery',
    description: 'Torn ACL rehabilitation program',
    icon: 'bi-bandaid',
    keywords: ['physio', 'rehab', 'knee'],
  });

  // Family Scopes
  const partner = scopeService.create({
    sphereId: familySphere.id,
    name: 'Partner',
    description: 'Relationship with significant other',
    icon: 'bi-heart',
    sharedWith: ['partner@email.com'],
  });

  const parents = scopeService.create({
    sphereId: familySphere.id,
    name: 'Parents',
    description: 'Relationship with parents',
    icon: 'bi-house-heart',
  });

  const wedding = scopeService.create({
    sphereId: familySphere.id,
    name: 'Wedding in Germany',
    description: 'Planning our wedding celebration in Munich',
    icon: 'bi-balloon-heart',
    color: '#f472b6',
    keywords: ['wedding', 'munich', 'germany', 'ceremony', 'reception'],
    sharedWith: ['partner@email.com', 'mom@email.com', 'wedding.planner@email.com'],
  });

  // Home Scopes
  const maintenance = scopeService.create({
    sphereId: homeSphere.id,
    name: 'Maintenance',
    description: 'Home repairs and upkeep',
    icon: 'bi-tools',
    keywords: ['fix', 'repair', 'clean'],
  });

  const kitchenReno = scopeService.create({
    sphereId: homeSphere.id,
    name: 'Kitchen Renovation',
    description: 'Kitchen remodel project',
    icon: 'bi-hammer',
    keywords: ['renovation', 'kitchen', 'contractor'],
  });

  // ===============================
  // GOALS
  // ===============================
  
  goalService.create({
    scopeId: q1Release.id,
    title: 'Ship Q1 Release',
    description: 'Complete all P0 features for Q1',
    targetDate: '2024-03-31',
    status: 'active',
    progress: 65,
  });

  goalService.create({
    scopeId: workouts.id,
    title: 'Run a 5K',
    description: 'Train for and complete a 5K race',
    targetDate: '2024-04-15',
    status: 'active',
    progress: 40,
  });

  goalService.create({
    scopeId: sideProject.id,
    title: 'Launch Argus MVP',
    description: 'Get the core features working and deployed',
    status: 'active',
    progress: 30,
  });

  goalService.create({
    scopeId: aclRecovery.id,
    title: 'Full Recovery',
    description: 'Return to normal physical activity',
    targetDate: '2024-06-01',
    status: 'active',
    progress: 20,
  });

  goalService.create({
    scopeId: wedding.id,
    title: 'Perfect Wedding Day',
    description: 'Execute a beautiful celebration in Munich',
    targetDate: '2024-09-14',
    status: 'active',
    progress: 45,
  });

  // ===============================
  // CONTEXT (Principles, Goals, Style, Reasoning, References)
  // ===============================
  
  // Guiding Principles (Global)
  contextService.create({
    type: 'principle',
    title: 'Lead with Kindness',
    content: `Approach every interaction—whether with colleagues, family, or strangers—with genuine kindness. This doesn't mean being a pushover; it means choosing compassion as the default response.\n\n**In practice:**\n- Give people the benefit of the doubt\n- Assume positive intent before reacting\n- Offer help without expecting recognition\n- Be patient with those who are struggling`,
    scopeIds: [],
    priority: 0,
    isActive: true,
  });

  contextService.create({
    type: 'principle',
    title: 'Stay Curious',
    content: `Maintain a beginner's mind. Ask questions even when you think you know the answer. Curiosity fuels learning, creativity, and connection.\n\n**In practice:**\n- Ask "why" and "how" more often\n- Read widely outside your field\n- Listen to understand, not to respond\n- Embrace "I don't know" as a starting point`,
    scopeIds: [],
    priority: 1,
    isActive: true,
  });

  contextService.create({
    type: 'principle',
    title: 'Bias Toward Action',
    content: `When in doubt, do something. Perfect is the enemy of good. Small steps compound into significant progress.\n\n**In practice:**\n- Set a 2-minute rule: if it takes less, do it now\n- Ship early, iterate often\n- Learn by doing, not just reading\n- Momentum matters more than perfection`,
    scopeIds: [],
    priority: 2,
    isActive: true,
  });

  contextService.create({
    type: 'principle',
    title: 'Protect Deep Work',
    content: `Guard your attention fiercely. The ability to focus without distraction is increasingly rare and increasingly valuable.\n\n**In practice:**\n- Block 2-3 hours daily for deep work\n- Turn off notifications during focus time\n- Say no to meetings that could be emails\n- Create rituals that signal "focus mode"`,
    scopeIds: [dayJob.id, sideProject.id],
    priority: 3,
    isActive: true,
  });

  // Intentions (via context)
  contextService.create({
    type: 'intention',
    title: 'Deliver a polished Q1 release',
    content: `I want the Q1 release to feel complete and professional. Users should experience smooth onboarding, fast performance, and clear documentation. The team should feel proud of what we ship.`,
    scopeIds: [q1Release.id],
    isActive: true,
  });

  contextService.create({
    type: 'intention',
    title: 'Build a sustainable running habit',
    content: `I want running to become a regular part of my life, not a chore. The goal isn't speed or distance—it's consistency and enjoyment. I want to look forward to my runs.`,
    scopeIds: [workouts.id],
    isActive: true,
  });

  contextService.create({
    type: 'intention',
    title: 'Create something I actually use',
    content: `Argus should be a tool I genuinely want to use every day. It should help me think more clearly, stay organized, and make better decisions. If I'm not using it myself, something is wrong.`,
    scopeIds: [sideProject.id],
    isActive: true,
  });

  // Communication Style
  contextService.create({
    type: 'style',
    title: 'Written Communication',
    content: `My writing style is clear, direct, and warm. I avoid jargon unless writing for specialists. I prefer active voice and short sentences.\n\n**Tone:** Professional but approachable\n**Structure:** Lead with the point, then support\n**Length:** As short as possible, as long as necessary`,
    examples: [
      "Instead of 'It would be greatly appreciated if you could...' → 'Could you please...'",
      "Instead of 'I wanted to reach out to...' → 'I'm writing to...'",
      "Always: Specific asks with clear deadlines",
    ],
    scopeIds: [],
    isActive: true,
  });

  contextService.create({
    type: 'style',
    title: 'Meeting Communication',
    content: `In meetings, I aim to be concise and constructive. I prepare talking points in advance and avoid dominating discussions.\n\n**Guidelines:**\n- Prepare 3 key points max\n- Ask questions that move things forward\n- Summarize decisions and action items\n- Follow up in writing within 24 hours`,
    scopeIds: [dayJob.id],
    isActive: true,
  });

  // Reasoning Patterns
  contextService.create({
    type: 'reasoning',
    title: 'First Principles Thinking',
    content: `When facing complex problems, break them down to fundamental truths and build up from there. Question assumptions rather than reasoning by analogy.\n\n**Process:**\n1. What are we really trying to solve?\n2. What do we know for certain?\n3. What assumptions are we making?\n4. What would we do if we started from scratch?`,
    scopeIds: [],
    isActive: true,
  });

  contextService.create({
    type: 'reasoning',
    title: 'Inversion',
    content: `Instead of asking "how do I succeed?", ask "what would guarantee failure?" Then avoid those things.\n\n**Application:**\n- Project planning: What would make this fail? Mitigate those.\n- Relationships: What behaviors destroy trust? Don't do them.\n- Health: What habits guarantee poor health? Eliminate them.`,
    scopeIds: [],
    isActive: true,
  });

  contextService.create({
    type: 'reasoning',
    title: 'Second-Order Thinking',
    content: `Consider not just the immediate consequences of a decision, but the consequences of those consequences.\n\n**Framework:**\n- First-order: What happens immediately?\n- Second-order: And then what happens?\n- Third-order: And then what happens after that?\n\nMost people stop at first-order. This is where opportunities and risks hide.`,
    scopeIds: [],
    isActive: true,
  });

  // References
  contextService.create({
    type: 'reference',
    title: 'Email Templates',
    content: `**Meeting Request:**\n\`\`\`\nSubject: [Topic] - Request for [Duration] meeting\n\nHi [Name],\n\nI'd like to discuss [specific topic]. Could we find [duration] this week?\n\nContext: [1-2 sentences]\nGoal: [What you want to accomplish]\n\nBest,\n[Name]\n\`\`\`\n\n**Follow-up:**\n\`\`\`\nSubject: Re: [Original subject] - Next steps\n\nHi [Name],\n\nThanks for the conversation. Here's what I captured:\n\n- Decision: [x]\n- Action items: [list with owners]\n- Next check-in: [date]\n\nLet me know if I missed anything.\n\`\`\``,
    source: 'Personal templates',
    scopeIds: [dayJob.id],
    isActive: true,
  });

  contextService.create({
    type: 'reference',
    title: 'Decision-Making Framework',
    content: `**For reversible decisions (two-way doors):**\nDecide quickly. You can always change course.\n\n**For irreversible decisions (one-way doors):**\n1. Write down the decision clearly\n2. List options with pros/cons\n3. Identify what information would change your mind\n4. Set a decision deadline\n5. Make the call and commit\n\n**Red flags:**\n- Analysis paralysis beyond 2 weeks\n- Seeking more opinions instead of deciding\n- Waiting for "perfect" information`,
    source: 'Adapted from Amazon leadership principles',
    scopeIds: [],
    isActive: true,
  });

  // ===============================
  // ZETTEL (Notes)
  // ===============================
  
  const z1 = zettelService.create({
    title: 'Ideas for Q2 Roadmap',
    content: '# Q2 Ideas\n\n- Feature A: Better search\n- Feature B: Mobile app\n- Feature C: Integrations\n\nNeed to prioritize based on user feedback.',
    scopeIds: [dayJob.id],
    tags: ['planning', 'ideas', 'roadmap'],
  });

  const z2 = zettelService.create({
    title: 'Morning Routine Optimization',
    content: '## Current routine\n1. Wake up 6am\n2. Coffee\n3. Journal\n4. Exercise\n\n## Improvements to try\n- Earlier wake time?\n- Meditation before coffee',
    scopeIds: [nutrition.id, workouts.id],
    tags: ['habits', 'optimization'],
  });

  const z3 = zettelService.create({
    title: 'Argus Architecture - Spheres & Scopes',
    content: '# Architecture\n\nSpheres = permanent life domains\nScopes = specific focuses that can be closed\n\nEverything flows into scopes:\n- Events\n- Notes\n- Goals\n- Messages\n\nThe agent uses scope context for reasoning.',
    scopeIds: [sideProject.id],
    tags: ['architecture', 'design'],
  });

  zettelService.link(z2.id, z3.id);

  // Wedding Notes
  const weddingGuests = zettelService.create({
    title: 'Guest List - Final Count',
    content: `# Wedding Guest List\n\n## Confirmed (78)\n- My side: 34 guests\n- Partner's side: 44 guests\n\n## Pending RSVPs (12)\n- Uncle Hans & family (4)\n- College friends group (8)\n\n## Dietary Restrictions\n- 5 vegetarian\n- 2 vegan\n- 3 gluten-free\n- 1 nut allergy (Aunt Maria)\n\n## Table Assignments\nNeed to finalize by Aug 20th`,
    scopeIds: [wedding.id],
    tags: ['wedding', 'guests', 'planning'],
  });

  const weddingVenue = zettelService.create({
    title: 'Venue Details - Schloss Nymphenburg',
    content: `# Schloss Nymphenburg\n\n**Address:** Schloss Nymphenburg 1, 80638 München\n\n## Timeline\n- 14:00 - Guest arrival\n- 15:00 - Ceremony in the garden\n- 16:00 - Cocktail hour\n- 18:00 - Dinner in the Orangery\n- 20:00 - Dancing & party\n- 00:00 - End\n\n## Contact\nEvent Manager: Frau Schmidt\nPhone: +49 89 1234567\nEmail: events@nymphenburg.de\n\n## Notes\n- Rain backup: indoor ceremony hall\n- Parking for 50 cars\n- Wheelchair accessible`,
    scopeIds: [wedding.id],
    tags: ['wedding', 'venue', 'logistics'],
  });

  const weddingVendors = zettelService.create({
    title: 'Vendor Contacts & Status',
    content: `# Wedding Vendors\n\n## Confirmed ✓\n- **Photographer:** Lisa Mueller (+49 176 xxx) - €3,500\n- **Florist:** Blumen König - €1,200\n- **DJ:** DJ Marco - €800\n- **Cake:** Konditorei Tanzer - €650\n\n## Pending\n- **String Quartet:** awaiting quote\n- **Photo booth:** comparing options\n\n## Payments\n- 50% deposits paid for all confirmed\n- Final payments due: Sept 1st`,
    scopeIds: [wedding.id],
    tags: ['wedding', 'vendors', 'budget'],
  });

  const weddingItinerary = zettelService.create({
    title: 'Travel Itinerary - Wedding Week',
    content: `# Wedding Week Schedule\n\n## Sept 10 (Tue) - Arrival\n- Flight: UA 123, SFO → MUC, arrives 14:30\n- Hotel: Bayerischer Hof (5 nights)\n- Evening: Dinner with parents\n\n## Sept 11 (Wed)\n- 10:00 Final venue walkthrough\n- 14:00 Marriage license at Standesamt\n- Evening: Free\n\n## Sept 12 (Thu) - Rehearsal\n- 15:00 Rehearsal at venue\n- 18:00 Rehearsal dinner (Hofbräuhaus)\n\n## Sept 13 (Fri)\n- Spa day / relaxation\n- Final prep & packing\n\n## Sept 14 (Sat) - WEDDING DAY! 🎉\n\n## Sept 15 (Sun)\n- 11:00 Brunch with guests\n- Evening: Flight home`,
    scopeIds: [wedding.id, partner.id],
    tags: ['wedding', 'travel', 'itinerary'],
  });

  zettelService.link(weddingGuests.id, weddingVenue.id);
  zettelService.link(weddingVenue.id, weddingVendors.id);

  // ===============================
  // CALENDAR EVENTS
  // ===============================
  
  // Today
  eventService.create({
    scopeId: dayJob.id,
    title: 'Team Standup',
    start: getDate(0, 9, 0),
    end: getDate(0, 9, 30),
    location: 'Zoom',
    description: 'Daily sync with the engineering team',
    source: 'google',
  });

  eventService.create({
    scopeId: dayJob.id,
    title: '1:1 with Manager',
    start: getDate(0, 14, 0),
    end: getDate(0, 14, 30),
    location: 'Conference Room B',
    description: 'Weekly check-in, discuss Q1 goals',
    source: 'google',
  });

  eventService.create({
    scopeId: parents.id,
    title: 'Dinner with Parents',
    start: getDate(0, 19, 0),
    end: getDate(0, 21, 0),
    location: 'Their place',
    description: 'Bring dessert!',
    source: 'argus',
  });

  // Tomorrow
  eventService.create({
    scopeId: q1Release.id,
    title: 'Product Review',
    start: getDate(1, 10, 0),
    end: getDate(1, 11, 30),
    location: 'Main Conference Room',
    description: 'Review Q1 roadmap with stakeholders',
    source: 'google',
  });

  eventService.create({
    scopeId: partner.id,
    title: 'Lunch Date',
    start: getDate(1, 12, 30),
    end: getDate(1, 13, 30),
    location: 'Cafe Nero',
    description: 'Weekly date lunch',
    source: 'argus',
  });

  // Day after
  eventService.create({
    scopeId: aclRecovery.id,
    title: 'Physio Appointment',
    start: getDate(2, 11, 0),
    end: getDate(2, 12, 0),
    location: "Dr. Smith's Office",
    description: 'Weekly physio session',
    source: 'google',
  });

  eventService.create({
    scopeId: q1Release.id,
    title: 'Sprint Planning',
    start: getDate(2, 14, 0),
    end: getDate(2, 16, 0),
    location: 'Zoom',
    description: 'Plan next sprint, groom backlog',
    source: 'google',
  });

  // Next week
  eventService.create({
    scopeId: partner.id,
    title: 'Date Night',
    start: getDate(5, 19, 0),
    end: getDate(5, 22, 0),
    location: 'TBD',
    description: 'Pick a restaurant',
    source: 'argus',
  });

  // Wedding Events
  eventService.create({
    scopeId: wedding.id,
    title: 'Call with Wedding Planner',
    start: getDate(1, 17, 0),
    end: getDate(1, 18, 0),
    location: 'Zoom',
    description: 'Review final timeline and vendor confirmations',
    source: 'google',
  });

  eventService.create({
    scopeId: wedding.id,
    title: 'Cake Tasting',
    start: getDate(4, 14, 0),
    end: getDate(4, 15, 30),
    location: 'Konditorei Tanzer, Munich (virtual)',
    description: 'Final cake design selection - video call with bakery',
    source: 'google',
  });

  eventService.create({
    scopeId: wedding.id,
    title: 'Suit Fitting',
    start: getDate(6, 11, 0),
    end: getDate(6, 12, 0),
    location: "Hugo Boss, Mall",
    description: 'Final alterations pickup',
    source: 'google',
  });

  eventService.create({
    scopeId: wedding.id,
    title: 'Flight to Munich',
    start: getDate(14, 8, 0),
    end: getDate(14, 20, 30),
    location: 'SFO → MUC',
    description: 'UA 123 - Wedding week begins!',
    source: 'google',
  });

  eventService.create({
    scopeId: wedding.id,
    title: 'Wedding Day! 💒',
    start: getDate(18, 14, 0),
    end: getDate(18, 23, 59),
    location: 'Schloss Nymphenburg, Munich',
    description: 'The big day!',
    source: 'argus',
  });

  // ===============================
  // TASKS
  // ===============================
  
  const task1 = taskService.create({
    title: 'Review PR #234',
    scopeId: dayJob.id,
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 30,
    priority: 'high',
    description: 'Code review for auth refactor',
  });

  const task2 = taskService.create({
    title: 'Write API documentation',
    scopeId: q1Release.id,
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 90,
    priority: 'medium',
    description: 'Document new endpoints',
  });

  const task3 = taskService.create({
    title: 'Prepare presentation slides',
    scopeId: q1Release.id,
    dueDate: getDate(2, 23, 59),
    estimatedMinutes: 60,
    priority: 'high',
    description: 'For product review meeting',
  });

  taskService.create({
    title: 'Meal prep Sunday',
    scopeId: nutrition.id,
    dueDate: getDate(3, 23, 59),
    estimatedMinutes: 90,
    priority: 'medium',
  });

  taskService.create({
    title: 'Do physio exercises',
    scopeId: aclRecovery.id,
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 30,
    priority: 'high',
  });

  taskService.create({
    title: 'Book yoga class',
    scopeId: workouts.id,
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 5,
    priority: 'low',
  });

  const task7 = taskService.create({
    title: 'Call contractor',
    scopeId: kitchenReno.id,
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 20,
    priority: 'high',
    description: 'Get quote for cabinets',
  });

  const task9 = taskService.create({
    title: 'Build sphere/scope hierarchy',
    scopeId: sideProject.id,
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 120,
    priority: 'high',
    description: 'Implement collapsible sidebar',
  });

  const task10 = taskService.create({
    title: 'Design scope detail page',
    scopeId: sideProject.id,
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 60,
    priority: 'medium',
  });

  // Wedding Tasks
  const weddingTask1 = taskService.create({
    title: 'Finalize guest seating chart',
    scopeId: wedding.id,
    dueDate: getDate(3, 23, 59),
    estimatedMinutes: 90,
    priority: 'high',
    description: 'Assign tables for all 78 confirmed guests, consider family dynamics',
  });

  const weddingTask2 = taskService.create({
    title: 'Send final RSVP reminder',
    scopeId: wedding.id,
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 30,
    priority: 'high',
    description: 'Email the 12 pending RSVPs - deadline is Friday',
  });

  taskService.create({
    title: 'Book airport transfer in Munich',
    scopeId: wedding.id,
    dueDate: getDate(5, 23, 59),
    estimatedMinutes: 20,
    priority: 'medium',
    description: 'Mercedes van for 4 people + luggage from MUC to hotel',
  });

  taskService.create({
    title: 'Confirm florist delivery time',
    scopeId: wedding.id,
    dueDate: getDate(2, 23, 59),
    estimatedMinutes: 15,
    priority: 'medium',
    description: 'Call Blumen König - flowers need to arrive by 11am on Sept 14',
  });

  taskService.create({
    title: 'Write wedding vows',
    scopeId: wedding.id,
    dueDate: getDate(7, 23, 59),
    estimatedMinutes: 120,
    priority: 'high',
    description: 'Personal vows for the ceremony - aim for 2-3 minutes',
  });

  taskService.create({
    title: 'Pick up wedding rings',
    scopeId: wedding.id,
    dueDate: getDate(4, 23, 59),
    estimatedMinutes: 30,
    priority: 'high',
    description: 'Rings ready at Cartier - bring ID',
  });

  const weddingTask7 = taskService.create({
    title: 'Pay final venue balance',
    scopeId: wedding.id,
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 15,
    priority: 'high',
    description: 'Wire €8,500 to Schloss Nymphenburg - deadline today!',
  });

  taskService.create({
    title: 'Coordinate photographer shot list',
    scopeId: wedding.id,
    dueDate: getDate(6, 23, 59),
    estimatedMinutes: 45,
    priority: 'medium',
    description: 'Share must-have family groupings with Lisa Mueller',
  });

  taskService.create({
    title: 'Arrange welcome bags for guests',
    scopeId: wedding.id,
    dueDate: getDate(10, 23, 59),
    estimatedMinutes: 60,
    priority: 'low',
    description: 'Munich treats, water, itinerary card - for hotel rooms',
  });

  taskService.create({
    title: 'Finalize ceremony music',
    scopeId: wedding.id,
    dueDate: getDate(3, 23, 59),
    estimatedMinutes: 30,
    priority: 'medium',
    description: 'Send song selections to string quartet',
    completed: true,
  });

  // ===============================
  // MESSAGES (Wedding communications)
  // ===============================

  messageService.create({
    scopeIds: [wedding.id],
    source: 'gmail',
    unread: false,
    subject: 'Re: Final Headcount Confirmation',
    snippet: 'Hi! Just confirming we will have 78 guests for dinner. The dietary restrictions breakdown is attached...',
    from: 'Frau Schmidt (Venue)',
    to: ['you@email.com'],
    timestamp: getDate(-1, 14, 30),
    threadId: 'venue-headcount',
  });

  messageService.create({
    scopeIds: [wedding.id],
    source: 'gmail',
    unread: true,
    subject: 'Invoice #4521 - Final Payment Due',
    snippet: 'Dear valued client, this is a reminder that your final payment of €8,500 is due by end of day today...',
    from: 'billing@nymphenburg.de',
    to: ['you@email.com'],
    timestamp: getDate(0, 9, 0),
    threadId: 'venue-payment',
  });

  messageService.create({
    scopeIds: [wedding.id],
    source: 'outlook',
    unread: false,
    subject: 'Photo booth options - 3 packages',
    snippet: 'Thanks for reaching out! I have attached 3 package options ranging from €400-€800. The premium includes...',
    from: 'info@munichphotobooth.de',
    to: ['you@email.com'],
    timestamp: getDate(-2, 11, 15),
    threadId: 'photobooth-inquiry',
  });

  messageService.create({
    scopeIds: [wedding.id],
    source: 'whatsapp',
    unread: true,
    snippet: 'So excited for your big day! Hans, myself and the kids (4 total) confirm we will attend. No dietary restrictions. See you soon! 🎉',
    from: 'Aunt Gertrude',
    to: ['Family Wedding Group'],
    timestamp: getDate(-3, 16, 45),
    threadId: 'rsvp-gertrude',
  });

  messageService.create({
    scopeIds: [wedding.id],
    source: 'gmail',
    unread: true,
    subject: 'Re: String Quartet Availability',
    snippet: 'Good news! We are available Sept 14th. Our rate for 3 hours is €1,200. Repertoire list attached. Let me know...',
    from: 'Munich Chamber Ensemble',
    to: ['you@email.com'],
    timestamp: getDate(0, 15, 20),
    threadId: 'string-quartet',
  });

  messageService.create({
    scopeIds: [wedding.id],
    source: 'outlook',
    unread: false,
    subject: 'Flight Confirmation - UA 123',
    snippet: 'Your flight is confirmed! Departing SFO Sept 10 at 8:00am, arriving MUC Sept 10 at 2:30pm...',
    from: 'United Airlines',
    to: ['you@email.com'],
    timestamp: getDate(-5, 8, 0),
    threadId: 'flight-confirm',
  });

  messageService.create({
    scopeIds: [wedding.id, partner.id],
    source: 'sms',
    unread: true,
    snippet: "Hi love! I've updated our shared doc with the final schedule. Can you review the rehearsal dinner guest list when you get a chance?",
    from: 'Partner',
    to: ['you'],
    timestamp: getDate(-1, 20, 30),
    threadId: 'partner-logistics',
  });

  messageService.create({
    scopeIds: [],
    source: 'sms',
    unread: true,
    snippet: "Hey! Running 10 mins late to dinner. Traffic is crazy. Order me a beer? 🍺",
    from: 'Mom',
    to: ['you'],
    timestamp: getDate(0, 18, 45),
    threadId: 'sms-mom',
  });

  messageService.create({
    scopeIds: [],
    source: 'linkedin',
    unread: true,
    snippet: "Hi! I saw your profile and would love to connect. I'm working on some exciting projects in the AI space that might interest you. Would be great to chat!",
    from: 'Sarah Chen',
    to: ['you'],
    timestamp: getDate(-1, 10, 15),
    threadId: 'linkedin-sarah',
  });

  // ===============================
  // TASK BLOCKS (scheduled time)
  // ===============================
  
  // Today
  taskBlockService.create({
    taskId: task1.id,
    title: 'Review PR #234',
    scopeId: dayJob.id,
    start: getDate(0, 10, 0),
    end: getDate(0, 10, 30),
  });

  taskBlockService.create({
    taskId: task9.id,
    title: 'Build sphere/scope hierarchy',
    scopeId: sideProject.id,
    start: getDate(0, 15, 0),
    end: getDate(0, 17, 0),
  });

  taskBlockService.create({
    taskId: task7.id,
    title: 'Call contractor',
    scopeId: kitchenReno.id,
    start: getDate(0, 11, 0),
    end: getDate(0, 11, 30),
  });

  taskBlockService.create({
    taskId: null,
    title: 'Gym - Leg Day',
    scopeId: workouts.id,
    start: getDate(0, 12, 0),
    end: getDate(0, 13, 0),
  });

  // Tomorrow
  taskBlockService.create({
    taskId: task2.id,
    title: 'Write API documentation',
    scopeId: q1Release.id,
    start: getDate(1, 8, 0),
    end: getDate(1, 9, 30),
  });

  taskBlockService.create({
    taskId: task10.id,
    title: 'Design scope detail page',
    scopeId: sideProject.id,
    start: getDate(1, 20, 0),
    end: getDate(1, 21, 0),
  });

  taskBlockService.create({
    taskId: null,
    title: 'Morning Run',
    scopeId: workouts.id,
    start: getDate(1, 6, 30),
    end: getDate(1, 7, 30),
  });

  // Day after
  taskBlockService.create({
    taskId: task3.id,
    title: 'Prepare presentation slides',
    scopeId: q1Release.id,
    start: getDate(2, 9, 0),
    end: getDate(2, 10, 30),
  });

  // Wedding task blocks
  taskBlockService.create({
    taskId: weddingTask7.id,
    title: 'Pay final venue balance',
    scopeId: wedding.id,
    start: getDate(0, 13, 0),
    end: getDate(0, 13, 30),
  });

  taskBlockService.create({
    taskId: weddingTask2.id,
    title: 'Send RSVP reminders',
    scopeId: wedding.id,
    start: getDate(1, 9, 0),
    end: getDate(1, 9, 30),
  });

  taskBlockService.create({
    taskId: weddingTask1.id,
    title: 'Work on seating chart',
    scopeId: wedding.id,
    start: getDate(2, 19, 0),
    end: getDate(2, 20, 30),
  });

  console.log('Demo data seeded successfully with Spheres & Scopes!');
  return true;
};

// ===================
// CLEAR ALL DATA
// ===================

export const clearAllData = () => {
  Object.values(STORAGE_KEYS).forEach(key => {
    localStorage.removeItem(key);
  });
  console.log('All Argus data cleared from localStorage');
};

// ===================
// LEGACY COMPATIBILITY (bucket → scope)
// ===================

// Alias for backwards compatibility during migration
export const bucketService = scopeService;

export default {
  spheres: sphereService,
  scopes: scopeService,
  buckets: scopeService, // Alias
  goals: goalService,
  context: contextService,
  zettel: zettelService,
  events: eventService,
  tasks: taskService,
  taskBlocks: taskBlockService,
  messages: messageService,
  seedDemoData,
  clearAllData,
};
