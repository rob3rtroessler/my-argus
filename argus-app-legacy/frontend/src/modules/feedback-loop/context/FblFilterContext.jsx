/**
 * Feedback Loop Filter Context
 * 
 * Manages:
 * - Global filters (hs, sl, date range)
 * - Tile-level filters (subscriptions)
 * - Pub/Sub connections between tiles
 */
import React, { createContext, useContext, useState, useCallback, useMemo } from 'react';

const FblFilterContext = createContext(null);

export function FblFilterProvider({ children }) {
  // Global filters applied across all tiles
  const [globalFilters, setGlobalFilters] = useState({
    hs: [],           // Health system codes
    sl: [],           // Service lines
    ifd_start: null,  // Input file date start
    ifd_end: null,    // Input file date end
  });
  
  // Tile-level filters (keyed by tile ID)
  const [tileFilters, setTileFilters] = useState({});
  
  // Connection graph: { subscriberId: [publisherId1, publisherId2, ...] }
  const [connections, setConnections] = useState({});
  
  // Registered tiles for dynamic discovery
  const [registeredTiles, setRegisteredTiles] = useState({});
  
  // ===========================================================================
  // Global Filter Management
  // ===========================================================================
  
  const updateGlobalFilter = useCallback((key, value) => {
    setGlobalFilters(prev => ({ ...prev, [key]: value }));
  }, []);
  
  const clearGlobalFilters = useCallback(() => {
    setGlobalFilters({
      hs: [],
      sl: [],
      ifd_start: null,
      ifd_end: null,
    });
  }, []);
  
  // ===========================================================================
  // Tile Registration
  // ===========================================================================
  
  const registerTile = useCallback((tileId, tileInfo) => {
    setRegisteredTiles(prev => ({
      ...prev,
      [tileId]: { ...tileInfo, registeredAt: Date.now() },
    }));
  }, []);
  
  const unregisterTile = useCallback((tileId) => {
    setRegisteredTiles(prev => {
      const next = { ...prev };
      delete next[tileId];
      return next;
    });
    // Also clean up any filters and connections
    setTileFilters(prev => {
      const next = { ...prev };
      delete next[tileId];
      return next;
    });
    setConnections(prev => {
      const next = { ...prev };
      delete next[tileId];
      // Also remove from any subscriber lists
      Object.keys(next).forEach(key => {
        next[key] = next[key].filter(id => id !== tileId);
      });
      return next;
    });
  }, []);
  
  // ===========================================================================
  // Tile Filter Management (Pub/Sub)
  // ===========================================================================
  
  /**
   * Set a filter for a specific tile (publisher)
   */
  const setFilter = useCallback((tileId, filter) => {
    setTileFilters(prev => {
      if (filter === null) {
        const next = { ...prev };
        delete next[tileId];
        return next;
      }
      return { ...prev, [tileId]: filter };
    });
  }, []);
  
  /**
   * Get aggregated filters for a subscriber tile
   * Combines global filters with filters from all connected publishers
   */
  const getFiltersForTile = useCallback((subscriberId) => {
    const publishers = connections[subscriberId] || [];
    
    // Start with global filters
    const aggregated = { ...globalFilters };
    
    // Add filters from connected publishers
    publishers.forEach(pubId => {
      const pubFilter = tileFilters[pubId];
      if (pubFilter) {
        // Merge filters (later publishers override earlier ones for same key)
        Object.assign(aggregated, pubFilter);
      }
    });
    
    return aggregated;
  }, [connections, globalFilters, tileFilters]);
  
  /**
   * Get the count of cases after applying all upstream filters
   */
  const getFilteredCaseCount = useCallback((subscriberId, totalCases) => {
    const publishers = connections[subscriberId] || [];
    
    // If no publishers connected, return total
    if (publishers.length === 0) {
      return totalCases;
    }
    
    // Return the minimum case count from all publishers' filters
    // (This is a simplification - actual filtering happens in the tile)
    let minCount = totalCases;
    publishers.forEach(pubId => {
      const pubFilter = tileFilters[pubId];
      if (pubFilter?.caseCount !== undefined) {
        minCount = Math.min(minCount, pubFilter.caseCount);
      }
    });
    
    return minCount;
  }, [connections, tileFilters]);
  
  // ===========================================================================
  // Connection Management
  // ===========================================================================
  
  /**
   * Connect a subscriber to a publisher
   */
  const addConnection = useCallback((subscriberId, publisherId) => {
    setConnections(prev => {
      const current = prev[subscriberId] || [];
      if (current.includes(publisherId)) return prev;
      return { ...prev, [subscriberId]: [...current, publisherId] };
    });
  }, []);
  
  /**
   * Remove a connection
   */
  const removeConnection = useCallback((subscriberId, publisherId) => {
    setConnections(prev => {
      const current = prev[subscriberId] || [];
      return { ...prev, [subscriberId]: current.filter(id => id !== publisherId) };
    });
  }, []);
  
  /**
   * Update all connections for a subscriber
   */
  const updateConnections = useCallback((subscriberId, publisherIds) => {
    setConnections(prev => ({ ...prev, [subscriberId]: publisherIds }));
  }, []);
  
  /**
   * Get publishers for a subscriber
   */
  const getPublishersFor = useCallback((subscriberId) => {
    return connections[subscriberId] || [];
  }, [connections]);
  
  /**
   * Get subscribers for a publisher
   */
  const getSubscribersFor = useCallback((publisherId) => {
    return Object.entries(connections)
      .filter(([_, pubs]) => pubs.includes(publisherId))
      .map(([subId]) => subId);
  }, [connections]);
  
  // ===========================================================================
  // Clear All
  // ===========================================================================
  
  const clearAllFilters = useCallback(() => {
    setTileFilters({});
    clearGlobalFilters();
  }, [clearGlobalFilters]);
  
  // ===========================================================================
  // Context Value
  // ===========================================================================
  
  const value = useMemo(() => ({
    // Global filters
    globalFilters,
    updateGlobalFilter,
    clearGlobalFilters,
    
    // Tile registration
    registeredTiles,
    registerTile,
    unregisterTile,
    
    // Tile filters (pub/sub)
    tileFilters,
    setFilter,
    getFiltersForTile,
    getFilteredCaseCount,
    
    // Connections
    connections,
    addConnection,
    removeConnection,
    updateConnections,
    getPublishersFor,
    getSubscribersFor,
    
    // Clear all
    clearAllFilters,
  }), [
    globalFilters, updateGlobalFilter, clearGlobalFilters,
    registeredTiles, registerTile, unregisterTile,
    tileFilters, setFilter, getFiltersForTile, getFilteredCaseCount,
    connections, addConnection, removeConnection, updateConnections, getPublishersFor, getSubscribersFor,
    clearAllFilters,
  ]);
  
  return (
    <FblFilterContext.Provider value={value}>
      {children}
    </FblFilterContext.Provider>
  );
}

export function useFblFilters() {
  const context = useContext(FblFilterContext);
  if (!context) {
    throw new Error('useFblFilters must be used within a FblFilterProvider');
  }
  return context;
}

export default FblFilterContext;

