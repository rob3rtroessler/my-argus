// E/M Analytics Context
// Manages filter state, data source, and provider/coder selection across tiles

import React, { createContext, useContext, useState, useCallback, useMemo, useEffect } from 'react';

const EMContext = createContext(null);

// Storage keys for persisting preferences (with other arrangement choices)
const DATA_SOURCE_STORAGE_KEY = 'argus_em_analytics_data_source';
const TILE_DATA_FLOW_BADGE_SETTINGS_KEY = 'argus_em_analytics_tile_data_flow_badge_settings';

export const EMProvider = ({ children }) => {
  // Data source (health system) - persisted in localStorage
  const [dataSource, setDataSourceState] = useState(() => {
    try {
      return localStorage.getItem(DATA_SOURCE_STORAGE_KEY) || 'MGB';
    } catch {
      return 'MGB';
    }
  });
  
  // Persist data source to localStorage
  useEffect(() => {
    try {
      localStorage.setItem(DATA_SOURCE_STORAGE_KEY, dataSource);
    } catch {
      // Ignore storage errors
    }
  }, [dataSource]);
  
  // Wrapper to also clear selection when changing data source
  const setDataSource = useCallback((source) => {
    setDataSourceState(source);
    setSelectedEntities([]);
    setSelectionMode('reset');
  }, []);
  
  // Global filters
  const [emCategory, setEmCategory] = useState('');
  const [subcategory, setSubcategory] = useState('');
  const [specialty, setSpecialty] = useState('');
  const [groupBy, setGroupBy] = useState('provider'); // 'provider' or 'coder'
  const [showBenchmarks, setShowBenchmarks] = useState(true);
  const [showConflicts, setShowConflicts] = useState(false);
  
  // Selected providers/coders (from Explorer to Provider List)
  const [selectedEntities, setSelectedEntities] = useState([]);
  const [selectionMode, setSelectionMode] = useState(null); // 'click', 'brush', 'reset'
  
  // All aggregated data (for Provider List default view)
  const [allAggregatedData, setAllAggregatedData] = useState([]);
  
  // Specialty aggregated data (for Specialty List and accurate filtering)
  const [allSpecialtyData, setAllSpecialtyData] = useState([]);
  
  // Provider detail modal state
  const [detailModalProvider, setDetailModalProvider] = useState(null);
  
  // Specialty detail modal state
  const [detailModalSpecialty, setDetailModalSpecialty] = useState(null);
  
  // Connection graph: { [subscriberId]: [publisherId1, publisherId2, ...] }
  const [connections, setConnections] = useState({});
  // Tile registry: { [tileId]: { type, title } } for connection UI
  const [registeredTiles, setRegisteredTiles] = useState({});
  
  // Tile-specific data flow badge visibility (persisted with arrangement choices)
  // { [tileId]: boolean }
  const [tileDataFlowBadgeSettings, setTileDataFlowBadgeSettings] = useState(() => {
    try {
      const stored = localStorage.getItem(TILE_DATA_FLOW_BADGE_SETTINGS_KEY);
      return stored ? JSON.parse(stored) : {};
    } catch {
      return {};
    }
  });
  
  // Get visibility for a specific tile (default true if not set)
  const getTileDataFlowBadgeVisibility = useCallback((tileId) => {
    return tileDataFlowBadgeSettings[tileId] !== false;
  }, [tileDataFlowBadgeSettings]);
  
  // Set visibility for a specific tile
  const setTileDataFlowBadgeVisibility = useCallback((tileId, visible) => {
    setTileDataFlowBadgeSettings((prev) => {
      const next = { ...prev, [tileId]: Boolean(visible) };
      try {
        localStorage.setItem(TILE_DATA_FLOW_BADGE_SETTINGS_KEY, JSON.stringify(next));
      } catch {
        // ignore
      }
      return next;
    });
  }, []);
  
  // Clear all filters
  const clearFilters = useCallback(() => {
    setEmCategory('');
    setSubcategory('');
    setSpecialty('');
    setShowConflicts(false);
  }, []);
  
  // Clear selection
  const clearSelection = useCallback(() => {
    setSelectedEntities([]);
    setSelectionMode('reset');
  }, []);
  
  // Update selection from Explorer
  const updateSelection = useCallback((entities, mode = 'brush') => {
    setSelectedEntities(entities);
    setSelectionMode(mode);
  }, []);
  
  // Connection management (for gear dropdown Connections view)
  const updateConnections = useCallback((subscriberId, publisherIds) => {
    setConnections(prev => ({ ...prev, [subscriberId]: publisherIds }));
  }, []);
  
  const registerTile = useCallback((tileId, type, title) => {
    setRegisteredTiles(prev => ({ ...prev, [tileId]: { type, title } }));
  }, []);
  
  const unregisterTile = useCallback((tileId) => {
    setRegisteredTiles(prev => {
      const next = { ...prev };
      delete next[tileId];
      return next;
    });
  }, []);
  
  const updateTileTitle = useCallback((tileId, newTitle) => {
    setRegisteredTiles(prev => ({
      ...prev,
      [tileId]: { ...(prev[tileId] || {}), title: newTitle },
    }));
  }, []);
  
  const value = useMemo(() => ({
    // Data source
    dataSource,
    setDataSource,
    
    // Filters
    emCategory,
    setEmCategory,
    subcategory,
    setSubcategory,
    specialty,
    setSpecialty,
    groupBy,
    setGroupBy,
    showBenchmarks,
    setShowBenchmarks,
    showConflicts,
    setShowConflicts,
    clearFilters,
    
    // Selection
    selectedEntities,
    selectionMode,
    updateSelection,
    clearSelection,
    
    // All data for default views
    allAggregatedData,
    setAllAggregatedData,
    
    // Specialty aggregated data
    allSpecialtyData,
    setAllSpecialtyData,
    
    // Provider detail modal
    detailModalProvider,
    setDetailModalProvider,
    
    // Specialty detail modal
    detailModalSpecialty,
    setDetailModalSpecialty,
    
    // Connections (for gear dropdown)
    connections,
    updateConnections,
    registeredTiles,
    registerTile,
    unregisterTile,
    updateTileTitle,
    // Tile-specific data flow badge visibility (gear dropdown toggle, persisted)
    getTileDataFlowBadgeVisibility,
    setTileDataFlowBadgeVisibility,
  }), [
    dataSource, setDataSource,
    emCategory, subcategory, specialty, groupBy, 
    showBenchmarks, showConflicts, clearFilters,
    selectedEntities, selectionMode, updateSelection, clearSelection,
    allAggregatedData, allSpecialtyData, detailModalProvider, detailModalSpecialty,
    connections, updateConnections, registeredTiles, registerTile, unregisterTile, updateTileTitle,
    getTileDataFlowBadgeVisibility, setTileDataFlowBadgeVisibility,
  ]);
  
  return (
    <EMContext.Provider value={value}>
      {children}
    </EMContext.Provider>
  );
};

export const useEMContext = () => {
  const context = useContext(EMContext);
  if (!context) {
    throw new Error('useEMContext must be used within an EMProvider');
  }
  return context;
};

export default EMContext;
