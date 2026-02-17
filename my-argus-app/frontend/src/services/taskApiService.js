/**
 * Task API Service
 * 
 * Wraps the tasks API and normalizes data between
 * backend format (snake_case) and frontend format (camelCase).
 */

import { tasksApi } from './api';

/**
 * Convert backend task to frontend format
 */
const toFrontend = (task) => {
  if (!task) return null;
  return {
    id: task.task_id,
    title: task.title,
    description: task.description,
    status: task.status,
    priority: task.priority,
    estimatedMinutes: task.estimated_minutes,
    energyLevel: task.energy_level,
    sphereId: task.sphere_id,
    scopeId: task.scope_id,
    dueDate: task.due_date,
    scheduledStart: task.scheduled_start,
    scheduledEnd: task.scheduled_end,
    recurrenceRule: task.recurrence_rule,
    parentTaskId: task.parent_task_id,
    blockedByTaskIds: task.blocked_by_task_ids,
    relatedMessageIds: task.related_message_ids,
    relatedNoteIds: task.related_note_ids,
    relatedEventIds: task.related_event_ids,
    aiGenerated: task.ai_generated,
    aiReasoning: task.ai_reasoning,
    optimizationStatus: task.optimization_status || 'manual_init',
    reasoningHistory: task.reasoning_history ? (typeof task.reasoning_history === 'string' ? JSON.parse(task.reasoning_history) : task.reasoning_history) : [],
    lastAiOptimizationAt: task.last_ai_optimization_at,
    tags: task.tags,
    source: task.source,
    sourceId: task.source_id,
    createdAt: task.created_at,
    updatedAt: task.updated_at,
    completedAt: task.completed_at,
    // Computed
    completed: task.status === 'completed',
    // Joined fields
    sphereName: task.sphere_name,
    scopeName: task.scope_name,
  };
};

/**
 * Convert frontend task to backend format
 */
const toBackend = (task) => {
  if (!task) return null;
  const result = {};
  
  if (task.title !== undefined) result.title = task.title;
  if (task.description !== undefined) result.description = task.description;
  if (task.status !== undefined) result.status = task.status;
  if (task.priority !== undefined) result.priority = task.priority;
  if (task.estimatedMinutes !== undefined) result.estimated_minutes = task.estimatedMinutes;
  if (task.energyLevel !== undefined) result.energy_level = task.energyLevel;
  if (task.sphereId !== undefined) result.sphere_id = task.sphereId;
  if (task.scopeId !== undefined) result.scope_id = task.scopeId;
  if (task.dueDate !== undefined) result.due_date = task.dueDate;
  if (task.scheduledStart !== undefined) result.scheduled_start = task.scheduledStart;
  if (task.scheduledEnd !== undefined) result.scheduled_end = task.scheduledEnd;
  if (task.recurrenceRule !== undefined) result.recurrence_rule = task.recurrenceRule;
  if (task.parentTaskId !== undefined) result.parent_task_id = task.parentTaskId;
  if (task.blockedByTaskIds !== undefined) result.blocked_by_task_ids = task.blockedByTaskIds;
  if (task.relatedMessageIds !== undefined) result.related_message_ids = task.relatedMessageIds;
  if (task.relatedNoteIds !== undefined) result.related_note_ids = task.relatedNoteIds;
  if (task.relatedEventIds !== undefined) result.related_event_ids = task.relatedEventIds;
  if (task.aiGenerated !== undefined) result.ai_generated = task.aiGenerated;
  if (task.aiReasoning !== undefined) result.ai_reasoning = task.aiReasoning;
  if (task.optimizationStatus !== undefined) result.optimization_status = task.optimizationStatus;
  if (task.reasoningHistory !== undefined) result.reasoning_history = JSON.stringify(task.reasoningHistory);
  if (task.lastAiOptimizationAt !== undefined) result.last_ai_optimization_at = task.lastAiOptimizationAt;
  if (task.tags !== undefined) result.tags = task.tags;
  if (task.source !== undefined) result.source = task.source;
  if (task.sourceId !== undefined) result.source_id = task.sourceId;
  
  // Handle completed boolean → status
  if (task.completed !== undefined && task.status === undefined) {
    result.status = task.completed ? 'completed' : 'pending';
  }
  
  return result;
};

/**
 * Task API Service - matches localStorage taskService interface
 */
export const taskApiService = {
  /**
   * Get all tasks
   */
  getAll: async (filters = {}) => {
    try {
      const tasks = await tasksApi.getAll(filters);
      return tasks.map(toFrontend);
    } catch (error) {
      console.error('Failed to fetch tasks:', error);
      return [];
    }
  },

  /**
   * Get task by ID
   */
  getById: async (id) => {
    try {
      const task = await tasksApi.getById(id);
      return toFrontend(task);
    } catch (error) {
      console.error('Failed to fetch task:', error);
      return null;
    }
  },

  /**
   * Get tasks by scope
   */
  getByScope: async (scopeId) => {
    try {
      const tasks = await tasksApi.getAll({ scope_id: scopeId });
      return tasks.map(toFrontend);
    } catch (error) {
      console.error('Failed to fetch tasks by scope:', error);
      return [];
    }
  },

  /**
   * Create a new task
   */
  create: async (task) => {
    try {
      const result = await tasksApi.create(toBackend(task));
      return { id: result.task_id, ...task };
    } catch (error) {
      console.error('Failed to create task:', error);
      throw error;
    }
  },

  /**
   * Update a task
   */
  update: async (id, updates) => {
    try {
      await tasksApi.update(id, toBackend(updates));
      return { id, ...updates };
    } catch (error) {
      console.error('Failed to update task:', error);
      throw error;
    }
  },

  /**
   * Delete a task
   */
  delete: async (id) => {
    try {
      await tasksApi.delete(id);
      return true;
    } catch (error) {
      console.error('Failed to delete task:', error);
      throw error;
    }
  },

  /**
   * Toggle task completion
   */
  toggleComplete: async (id, currentlyCompleted) => {
    try {
      if (!currentlyCompleted) {
        // Mark as completed
        await tasksApi.complete(id);
      } else {
        // Reopen - set status back to pending
        await tasksApi.update(id, { status: 'pending' });
      }
      return true;
    } catch (error) {
      console.error('Failed to toggle task completion:', error);
      throw error;
    }
  },
};

export default taskApiService;
