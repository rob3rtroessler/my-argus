/**
 * Event API Service
 * 
 * Wraps the events API and normalizes data between
 * backend format (snake_case) and frontend format (camelCase).
 */

import { eventsApi } from './api';

/**
 * Convert backend event to frontend format
 */
const toFrontend = (event) => {
  if (!event) return null;
  return {
    id: event.event_id,
    eventId: event.event_id,
    title: event.title,
    description: event.description,
    location: event.location,
    // Timing - multiple formats for compatibility
    start: event.start_time,
    end: event.end_time,
    startTime: event.start_time,
    endTime: event.end_time,
    allDay: event.is_all_day,
    timezone: event.timezone,
    recurrenceRule: event.recurrence_rule,
    // Classification
    sphereId: event.sphere_id,
    scopeId: event.scope_id,
    // Type & Status
    eventType: event.event_type,
    status: event.status,
    // Google Calendar
    gcalId: event.gcal_id,
    gcalHtmlLink: event.gcal_html_link,
    gcalAttendees: event.gcal_attendees,
    // Argus State
    argusStatus: event.argus_status,
    // Timestamps
    createdAt: event.created_at,
    updatedAt: event.updated_at,
    // Joined fields
    sphereName: event.sphere_name,
    sphereColor: event.sphere_color,
    scopeName: event.scope_name,
    scopeFullName: event.scope_full_name,
    scopeColor: event.scope_color,
    // For calendar compatibility
    type: 'event',
    source: event.gcal_id ? 'google' : 'argus',
  };
};

/**
 * Convert frontend event to backend format
 * Only includes fields that exist in the database schema
 */
const toBackend = (event) => {
  if (!event) return null;
  const result = {};
  
  // Core content
  if (event.title !== undefined) result.title = event.title;
  if (event.description !== undefined) result.description = event.description;
  if (event.location !== undefined) result.location = event.location;
  
  // Timing
  if (event.startTime !== undefined) result.start_time = event.startTime;
  if (event.start_time !== undefined) result.start_time = event.start_time;
  if (event.endTime !== undefined) result.end_time = event.endTime;
  if (event.end_time !== undefined) result.end_time = event.end_time;
  if (event.allDay !== undefined) result.is_all_day = event.allDay;
  if (event.timezone !== undefined) result.timezone = event.timezone;
  if (event.recurrenceRule !== undefined) result.recurrence_rule = event.recurrenceRule;
  
  // Classification
  if (event.sphereId !== undefined) result.sphere_id = event.sphereId;
  if (event.sphere_id !== undefined) result.sphere_id = event.sphere_id;
  if (event.scopeId !== undefined) result.scope_id = event.scopeId;
  if (event.scope_id !== undefined) result.scope_id = event.scope_id;
  
  // Type & Status
  if (event.eventType !== undefined) result.event_type = event.eventType;
  if (event.event_type !== undefined) result.event_type = event.event_type;
  if (event.status !== undefined) result.status = event.status;
  
  // Google Calendar (for synced events)
  if (event.gcalId !== undefined) result.gcal_id = event.gcalId;
  
  return result;
};

/**
 * Event API Service - wraps backend API
 */
export const eventApiService = {
  /**
   * Get all events
   */
  getAll: async (filters = {}) => {
    try {
      const events = await eventsApi.getAll(filters);
      return events.map(toFrontend);
    } catch (error) {
      console.error('Failed to fetch events:', error);
      return [];
    }
  },

  /**
   * Get event by ID
   */
  getById: async (id) => {
    try {
      const event = await eventsApi.getById(id);
      return toFrontend(event);
    } catch (error) {
      console.error('Failed to fetch event:', error);
      return null;
    }
  },

  /**
   * Get events by scope
   */
  getByScope: async (scopeId) => {
    try {
      const events = await eventsApi.getAll({ scope_id: scopeId });
      return events.map(toFrontend);
    } catch (error) {
      console.error('Failed to fetch events by scope:', error);
      return [];
    }
  },

  /**
   * Get events by date range
   */
  getByDateRange: async (start, end) => {
    try {
      const events = await eventsApi.getAll({ 
        start_after: start.toISOString(),
        start_before: end.toISOString()
      });
      return events.map(toFrontend);
    } catch (error) {
      console.error('Failed to fetch events by date range:', error);
      return [];
    }
  },

  /**
   * Create a new event
   */
  create: async (event) => {
    try {
      const backendEvent = toBackend(event);
      const result = await eventsApi.create(backendEvent);
      return { id: result.event_id, ...event };
    } catch (error) {
      console.error('Failed to create event:', error);
      throw error;
    }
  },

  /**
   * Update an event
   */
  update: async (id, updates) => {
    try {
      const backendUpdates = toBackend(updates);
      await eventsApi.update(id, backendUpdates);
      return { id, ...updates };
    } catch (error) {
      console.error('Failed to update event:', error);
      throw error;
    }
  },

  /**
   * Delete an event
   */
  delete: async (id) => {
    try {
      await eventsApi.delete(id);
      return true;
    } catch (error) {
      console.error('Failed to delete event:', error);
      throw error;
    }
  },
};

export default eventApiService;
