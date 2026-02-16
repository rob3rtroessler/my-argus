/**
 * Mock data for development
 * This will be replaced with real API calls later
 */

// Buckets - life domains
export const mockBuckets = [
  {
    id: 'work',
    name: 'Work',
    color: '#6366f1', // indigo
    icon: 'bi-briefcase',
    owner: 'me',
    shared: false,
  },
  {
    id: 'fitness',
    name: 'Fitness',
    color: '#10b981', // green
    icon: 'bi-heart-pulse',
    owner: 'me',
    shared: false,
  },
  {
    id: 'personal',
    name: 'Personal',
    color: '#f59e0b', // amber
    icon: 'bi-person',
    owner: 'me',
    shared: false,
  },
  {
    id: 'family',
    name: 'Family',
    color: '#ec4899', // pink
    icon: 'bi-house-heart',
    owner: 'me',
    shared: true,
    sharedWith: ['partner@email.com'],
  },
  {
    id: 'side-project',
    name: 'Side Project',
    color: '#8b5cf6', // purple
    icon: 'bi-rocket',
    owner: 'me',
    shared: true,
    sharedWith: ['collaborator@email.com'],
  },
];

// Helper to get dates relative to today
const today = new Date();
const getDate = (daysOffset, hours = 9, minutes = 0) => {
  const d = new Date(today);
  d.setDate(d.getDate() + daysOffset);
  d.setHours(hours, minutes, 0, 0);
  return d.toISOString();
};

// Mock calendar events (meetings, appointments - fixed time)
export const mockEvents = [
  // Today
  {
    id: 'evt-1',
    type: 'event',
    title: 'Team Standup',
    bucketId: 'work',
    start: getDate(0, 9, 0),
    end: getDate(0, 9, 30),
    location: 'Zoom',
    description: 'Daily sync with the engineering team',
    source: 'google',
  },
  {
    id: 'evt-2',
    type: 'event',
    title: '1:1 with Manager',
    bucketId: 'work',
    start: getDate(0, 14, 0),
    end: getDate(0, 14, 30),
    location: 'Conference Room B',
    description: 'Weekly check-in, discuss Q1 goals',
    source: 'google',
  },
  {
    id: 'evt-3',
    type: 'event',
    title: 'Dinner with Parents',
    bucketId: 'family',
    start: getDate(0, 19, 0),
    end: getDate(0, 21, 0),
    location: 'Their place',
    description: 'Bring dessert!',
    source: 'argus',
  },

  // Tomorrow
  {
    id: 'evt-4',
    type: 'event',
    title: 'Product Review',
    bucketId: 'work',
    start: getDate(1, 10, 0),
    end: getDate(1, 11, 30),
    location: 'Main Conference Room',
    description: 'Review Q1 roadmap with stakeholders',
    source: 'google',
  },
  {
    id: 'evt-5',
    type: 'event',
    title: 'Lunch with Alex',
    bucketId: 'personal',
    start: getDate(1, 12, 30),
    end: getDate(1, 13, 30),
    location: 'Cafe Nero',
    description: 'Catch up',
    source: 'argus',
  },

  // Day after tomorrow
  {
    id: 'evt-6',
    type: 'event',
    title: 'Dentist Appointment',
    bucketId: 'personal',
    start: getDate(2, 11, 0),
    end: getDate(2, 12, 0),
    location: 'Dr. Smith\'s Office',
    description: 'Regular checkup',
    source: 'google',
  },
  {
    id: 'evt-7',
    type: 'event',
    title: 'Sprint Planning',
    bucketId: 'work',
    start: getDate(2, 14, 0),
    end: getDate(2, 16, 0),
    location: 'Zoom',
    description: 'Plan next sprint, groom backlog',
    source: 'google',
  },

  // Next week
  {
    id: 'evt-8',
    type: 'event',
    title: 'Date Night',
    bucketId: 'family',
    start: getDate(5, 19, 0),
    end: getDate(5, 22, 0),
    location: 'TBD',
    description: 'Pick a restaurant',
    source: 'argus',
  },
];

// Mock tasks (to-dos that can be scheduled)
export const mockTasks = [
  // Work tasks
  {
    id: 'task-1',
    type: 'task',
    title: 'Review PR #234',
    bucketId: 'work',
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 30,
    priority: 'high',
    completed: false,
    description: 'Code review for auth refactor',
  },
  {
    id: 'task-2',
    type: 'task',
    title: 'Write API documentation',
    bucketId: 'work',
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 90,
    priority: 'medium',
    completed: false,
    description: 'Document new endpoints',
  },
  {
    id: 'task-3',
    type: 'task',
    title: 'Prepare presentation slides',
    bucketId: 'work',
    dueDate: getDate(2, 23, 59),
    estimatedMinutes: 60,
    priority: 'high',
    completed: false,
    description: 'For product review meeting',
  },
  {
    id: 'task-4',
    type: 'task',
    title: 'Update project roadmap',
    bucketId: 'work',
    dueDate: getDate(3, 23, 59),
    estimatedMinutes: 45,
    priority: 'low',
    completed: false,
  },

  // Fitness tasks
  {
    id: 'task-5',
    type: 'task',
    title: 'Plan weekly workouts',
    bucketId: 'fitness',
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 15,
    priority: 'medium',
    completed: false,
  },
  {
    id: 'task-6',
    type: 'task',
    title: 'Book yoga class',
    bucketId: 'fitness',
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 5,
    priority: 'low',
    completed: false,
  },

  // Personal tasks
  {
    id: 'task-7',
    type: 'task',
    title: 'Call insurance company',
    bucketId: 'personal',
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 20,
    priority: 'high',
    completed: false,
    description: 'About the claim',
  },
  {
    id: 'task-8',
    type: 'task',
    title: 'Order birthday gift',
    bucketId: 'family',
    dueDate: getDate(3, 23, 59),
    estimatedMinutes: 30,
    priority: 'medium',
    completed: false,
  },

  // Side project tasks
  {
    id: 'task-9',
    type: 'task',
    title: 'Build calendar time grid',
    bucketId: 'side-project',
    dueDate: getDate(0, 23, 59),
    estimatedMinutes: 120,
    priority: 'high',
    completed: false,
    description: 'Motion-style calendar for Argus',
  },
  {
    id: 'task-10',
    type: 'task',
    title: 'Design task sidebar',
    bucketId: 'side-project',
    dueDate: getDate(1, 23, 59),
    estimatedMinutes: 60,
    priority: 'medium',
    completed: false,
  },
];

// Task blocks (scheduled time to work on tasks)
export const mockTaskBlocks = [
  // Today
  {
    id: 'block-1',
    type: 'taskBlock',
    taskId: 'task-1',
    title: 'Review PR #234',
    bucketId: 'work',
    start: getDate(0, 10, 0),
    end: getDate(0, 10, 30),
  },
  {
    id: 'block-2',
    type: 'taskBlock',
    taskId: 'task-9',
    title: 'Build calendar time grid',
    bucketId: 'side-project',
    start: getDate(0, 15, 0),
    end: getDate(0, 17, 0),
  },
  {
    id: 'block-3',
    type: 'taskBlock',
    taskId: 'task-7',
    title: 'Call insurance company',
    bucketId: 'personal',
    start: getDate(0, 11, 0),
    end: getDate(0, 11, 30),
  },
  // Gym block (recurring habit - treated as task block)
  {
    id: 'block-4',
    type: 'taskBlock',
    taskId: null, // No linked task, just a time block
    title: 'Gym - Leg Day',
    bucketId: 'fitness',
    start: getDate(0, 12, 0),
    end: getDate(0, 13, 0),
  },

  // Tomorrow
  {
    id: 'block-5',
    type: 'taskBlock',
    taskId: 'task-2',
    title: 'Write API documentation',
    bucketId: 'work',
    start: getDate(1, 8, 0),
    end: getDate(1, 9, 30),
  },
  {
    id: 'block-6',
    type: 'taskBlock',
    taskId: 'task-10',
    title: 'Design task sidebar',
    bucketId: 'side-project',
    start: getDate(1, 20, 0),
    end: getDate(1, 21, 0),
  },
  {
    id: 'block-7',
    type: 'taskBlock',
    taskId: null,
    title: 'Morning Run',
    bucketId: 'fitness',
    start: getDate(1, 6, 30),
    end: getDate(1, 7, 30),
  },

  // Day after
  {
    id: 'block-8',
    type: 'taskBlock',
    taskId: 'task-3',
    title: 'Prepare presentation slides',
    bucketId: 'work',
    start: getDate(2, 9, 0),
    end: getDate(2, 10, 30),
  },
];

// Mock users for sharing UI
export const mockUsers = [
  { id: 'me', email: 'rob@example.com', name: 'Rob (You)' },
  { id: 'partner', email: 'partner@email.com', name: 'Partner' },
  { id: 'collaborator', email: 'collaborator@email.com', name: 'Alex' },
];

// Helper functions
export const getBucketById = (id) => mockBuckets.find(b => b.id === id);
export const getTaskById = (id) => mockTasks.find(t => t.id === id);

export const getEventsByBucket = (bucketId) => mockEvents.filter(e => e.bucketId === bucketId);
export const getTasksByBucket = (bucketId) => mockTasks.filter(t => t.bucketId === bucketId);

// Get all calendar items (events + task blocks) for a date range
export const getCalendarItemsForDate = (date) => {
  const dateStr = date.toDateString();
  
  const events = mockEvents.filter(e => {
    const eventDate = new Date(e.start).toDateString();
    return eventDate === dateStr;
  });
  
  const blocks = mockTaskBlocks.filter(b => {
    const blockDate = new Date(b.start).toDateString();
    return blockDate === dateStr;
  });
  
  return [...events, ...blocks].sort((a, b) => new Date(a.start) - new Date(b.start));
};

// Get unscheduled tasks (tasks without blocks today)
export const getUnscheduledTasks = () => {
  const scheduledTaskIds = new Set(mockTaskBlocks.filter(b => b.taskId).map(b => b.taskId));
  return mockTasks.filter(t => !t.completed && !scheduledTaskIds.has(t.id));
};

// Priority colors
export const priorityColors = {
  high: '#ef4444',
  medium: '#f59e0b', 
  low: '#6b7280',
};
