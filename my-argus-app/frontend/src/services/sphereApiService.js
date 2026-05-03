/**
 * Sphere & Scope API Services
 * 
 * Fetches spheres and scopes from the Databricks backend API
 * instead of localStorage.
 * 
 * Provides interface compatible with sphereService/scopeService from storage.js
 */

import { spheresApi, scopesApi, statsApi } from './api';


// ===================
// SPHERES API SERVICE
// ===================

export const sphereApiService = {
  /**
   * Get all spheres for current user
   */
  getAll: async () => {
    try {
      const spheres = await spheresApi.getAll();
      return spheres;
    } catch (error) {
      console.error('Failed to fetch spheres:', error);
      return [];
    }
  },

  /**
   * Get sphere by ID
   */
  getById: async (id) => {
    try {
      return await spheresApi.getById(id);
    } catch (error) {
      console.error('Failed to fetch sphere:', error);
      return null;
    }
  },

  /**
   * Get all scopes for a sphere
   */
  getScopes: async (sphereId) => {
    try {
      return await scopesApi.getAll({ sphere_id: sphereId });
    } catch (error) {
      console.error('Failed to fetch scopes for sphere:', error);
      return [];
    }
  },

  /**
   * Create a new sphere
   * @param {Object} sphere - { name, description, color, icon, aiPriorityWeight, gmailLabelName }
   */
  create: async (sphere) => {
    try {
      return await spheresApi.create(sphere);
    } catch (error) {
      console.error('Failed to create sphere:', error);
      throw error;
    }
  },

  /**
   * Update a sphere
   * @param {string} id - Sphere ID
   * @param {Object} updates - { name?, description?, color?, icon?, aiPriorityWeight?, gmailLabelName?, isArchived? }
   */
  update: async (id, updates) => {
    try {
      return await spheresApi.update(id, updates);
    } catch (error) {
      console.error('Failed to update sphere:', error);
      throw error;
    }
  },

  /**
   * Delete a sphere (soft delete by default)
   * @param {string} id - Sphere ID
   * @param {boolean} hardDelete - Permanently delete if true
   */
  delete: async (id, hardDelete = false) => {
    try {
      return await spheresApi.delete(id, hardDelete);
    } catch (error) {
      console.error('Failed to delete sphere:', error);
      throw error;
    }
  },
};


// ===================
// SCOPES API SERVICE
// ===================

export const scopeApiService = {
  /**
   * Get all scopes for current user
   */
  getAll: async () => {
    try {
      const scopes = await scopesApi.getAll();
      return scopes;
    } catch (error) {
      console.error('Failed to fetch scopes:', error);
      return [];
    }
  },

  /**
   * Get scope by ID
   */
  getById: async (id) => {
    try {
      return await scopesApi.getById(id);
    } catch (error) {
      console.error('Failed to fetch scope:', error);
      return null;
    }
  },

  /**
   * Get scopes filtered by sphere
   */
  getBySphere: async (sphereId) => {
    try {
      return await scopesApi.getAll({ sphere_id: sphereId });
    } catch (error) {
      console.error('Failed to fetch scopes for sphere:', error);
      return [];
    }
  },

  /**
   * Get effective color (scope's own color or inherited from sphere)
   */
  getColor: (scope) => {
    // If scope has its own color, use it
    if (scope.color) return scope.color;
    // Otherwise use the sphere color (which is included in the API response)
    return scope.sphereColor || '#6366f1';
  },

  /**
   * Get active scopes only
   */
  getActive: async () => {
    try {
      const scopes = await scopesApi.getAll();
      return scopes.filter(s => s.status === 'active');
    } catch (error) {
      console.error('Failed to fetch active scopes:', error);
      return [];
    }
  },

  /**
   * Create a new scope
   * @param {Object} scope - { sphereId, name, description, color, aiPriorityWeight, gmailLabelName }
   */
  create: async (scope) => {
    try {
      return await scopesApi.create(scope);
    } catch (error) {
      console.error('Failed to create scope:', error);
      throw error;
    }
  },

  /**
   * Update a scope
   * @param {string} id - Scope ID
   * @param {Object} updates - { name?, description?, color?, aiPriorityWeight?, gmailLabelName?, isArchived?, sphereId? }
   */
  update: async (id, updates) => {
    try {
      return await scopesApi.update(id, updates);
    } catch (error) {
      console.error('Failed to update scope:', error);
      throw error;
    }
  },

  /**
   * Delete a scope (soft delete by default)
   * @param {string} id - Scope ID
   * @param {boolean} hardDelete - Permanently delete if true
   */
  delete: async (id, hardDelete = false) => {
    try {
      return await scopesApi.delete(id, hardDelete);
    } catch (error) {
      console.error('Failed to delete scope:', error);
      throw error;
    }
  },

  /**
   * Get stats (task counts) for all scopes
   * @returns {Object} { scopeId: { totalTasks, openTasks, completedTasks } }
   */
  getStats: async () => {
    try {
      return await statsApi.getScopeStats();
    } catch (error) {
      console.error('Failed to fetch scope stats:', error);
      return {};
    }
  },
};


export default {
  spheres: sphereApiService,
  scopes: scopeApiService,
};
