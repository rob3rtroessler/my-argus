import React, { createContext, useContext, useState, useMemo, useCallback, useEffect, useRef } from 'react';

/**
 * CaseFilterContext
 * 
 * Manages the global filter state, connection graph, and tile registry.
 * 
 * State Structure:
 * 1. filters: { [tileId]: filterValue }
 *    - Stores the output filter of each tile.
 * 
 * 2. connections: { [subscriberId]: [publisherId1, publisherId2, ...] }
 *    - Defines which tiles feed into which.
 * 
 * 3. registeredTiles: { [tileId]: { type, title } }
 *    - Registry of all active tiles for dynamic wiring UI
 */

const CaseFilterContext = createContext(null);

export const CaseFilterProvider = ({ children, initialConnections = {} }) => {
  // 1. Filter State: { "summary_01": { min: 0, max: 5 }, "slicer_hs": ["PHHS"] }
  const [filters, setFilters] = useState({});

  // 2. Connection Graph: { "explorer_01": ["summary_01"] }
  const [connections, setConnections] = useState({});

  // 3. Tile Registry: { "slicer_cpt": { type: "SLICER", title: "CPT Slicer" } }
  const [registeredTiles, setRegisteredTiles] = useState({});

  // Track if initial connections have been applied
  const initialConnectionsApplied = useRef(false);

  // Apply initial connections on mount (if provided)
  useEffect(() => {
    if (!initialConnectionsApplied.current && Object.keys(initialConnections).length > 0) {
      setConnections(initialConnections);
      initialConnectionsApplied.current = true;
    }
  }, [initialConnections]);

  // Action: Set a specific filter for a publisher ID
  const setFilter = useCallback((publisherId, value) => {
    setFilters(prev => {
      if (value === null || value === undefined) {
        const next = { ...prev };
        delete next[publisherId];
        return next;
      }
      return { ...prev, [publisherId]: value };
    });
  }, []);

  // Action: Update connections for a subscriber
  const updateConnections = useCallback((subscriberId, publisherIds) => {
    setConnections(prev => ({
        ...prev,
        [subscriberId]: publisherIds
    }));
  }, []);

  // Action: Register a tile
  const registerTile = useCallback((tileId, type, title) => {
    setRegisteredTiles(prev => ({
      ...prev,
      [tileId]: { type, title }
    }));
  }, []);

  // Action: Unregister a tile (on unmount)
  // NOTE: We intentionally do NOT clear connections here.
  // Tiles may re-mount due to React re-renders, and we want connections to persist.
  // Connections are only cleared when explicitly changed by the user.
  const unregisterTile = useCallback((tileId) => {
    setRegisteredTiles(prev => {
      const next = { ...prev };
      delete next[tileId];
      return next;
    });
  }, []);

  // Action: Update tile title
  const updateTileTitle = useCallback((tileId, newTitle) => {
    setRegisteredTiles(prev => ({
      ...prev,
      [tileId]: { ...prev[tileId], title: newTitle }
    }));
  }, []);

  // Selector: Get all active filters relevant for a subscriber
  const getUpstreamFilters = useCallback((subscriberId) => {
      const upstreamIds = connections[subscriberId] || [];
      const relevantFilters = {};
      
      upstreamIds.forEach(pid => {
          if (filters[pid]) {
              relevantFilters[pid] = filters[pid];
          }
      });
      return relevantFilters;
  }, [connections, filters]);

  // Selector: Get list of tiles that subscribe TO this publisher (for "OUT" badges)
  const getDownstreamTiles = useCallback((publisherId) => {
      return Object.keys(connections).filter(subId => 
        connections[subId].includes(publisherId)
      );
  }, [connections]);

  // Action: Clear all filters (Global Reset)
  const clearAllFilters = useCallback(() => {
    setFilters({});
  }, []);

  const value = useMemo(() => ({
    filters,
    connections,
    registeredTiles,
    setFilter,
    updateConnections,
    registerTile,
    unregisterTile,
    updateTileTitle,
    getUpstreamFilters,
    getDownstreamTiles,
    clearAllFilters
  }), [
    filters, 
    connections, 
    registeredTiles,
    setFilter, 
    updateConnections, 
    registerTile,
    unregisterTile,
    updateTileTitle,
    getUpstreamFilters, 
    getDownstreamTiles, 
    clearAllFilters
  ]);

  return (
    <CaseFilterContext.Provider value={value}>
      {children}
    </CaseFilterContext.Provider>
  );
};

// Hook for easy access
export const useCaseFilters = () => {
  const context = useContext(CaseFilterContext);
  if (!context) {
    throw new Error('useCaseFilters must be used within a CaseFilterProvider');
  }
  return context;
};

// Export context for components that need to safely check if they're inside a provider
export default CaseFilterContext;
