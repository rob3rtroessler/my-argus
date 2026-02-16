/**
 * CuratorContext
 * 
 * Central state management for the Curator module.
 * 
 * Data Flow:
 *   rawHierarchyData (API) → filteredData (apply track) → displayData (nested tree for D3)
 * 
 * Key Concepts:
 *   - hierarchy: Ordered list of dimensions (e.g., ['service_line', 'health_system_code', ...])
 *   - track: Preselections that SHIFT the sunburst root (e.g., {service_line: ['Radiology']})
 *   - displayData: The final nested tree structure D3 renders
 */
import React, { createContext, useContext, useState, useCallback, useMemo, useEffect } from 'react';
import * as d3 from 'd3';

// Default hierarchy (can be customized in Hierarchy Builder)
const DEFAULT_HIERARCHY = [
  'health_system_code',
  'service_line',
  'automation_category',
];

// localStorage keys
const STORAGE_KEYS = {
  SESSION: 'curator_session',    // Auto-saved session (not in Load list)
  DRAFTS: 'curator_drafts',      // Explicitly saved drafts (in Load list)
};

// Max number of drafts to keep
const MAX_DRAFTS = 10;

// ═══════════════════════════════════════════════════════════════════════════
// LOCAL STORAGE UTILITIES
// ═══════════════════════════════════════════════════════════════════════════
const storage = {
  // Session: Auto-saved work in progress (NOT shown in Load list)
  getSession: () => {
    try {
      const data = localStorage.getItem(STORAGE_KEYS.SESSION);
      return data ? JSON.parse(data) : null;
    } catch (e) {
      console.warn('Failed to load session:', e);
      return null;
    }
  },
  
  saveSession: (session) => {
    try {
      localStorage.setItem(STORAGE_KEYS.SESSION, JSON.stringify(session));
    } catch (e) {
      console.warn('Failed to save session:', e);
    }
  },
  
  clearSession: () => {
    try {
      localStorage.removeItem(STORAGE_KEYS.SESSION);
    } catch (e) {
      console.warn('Failed to clear session:', e);
    }
  },
  
  // Drafts: Explicitly saved drafts (shown in Load list)
  getDrafts: () => {
    try {
      const data = localStorage.getItem(STORAGE_KEYS.DRAFTS);
      return data ? JSON.parse(data) : [];
    } catch (e) {
      console.warn('Failed to load drafts:', e);
      return [];
    }
  },
  
  saveDraft: (draft) => {
    try {
      const drafts = storage.getDrafts();
      // Remove existing draft with same ticket number
      const filtered = drafts.filter(d => d.ticketNumber !== draft.ticketNumber);
      // Add new draft at the beginning
      const updated = [{ ...draft, isLocalDraft: true }, ...filtered].slice(0, MAX_DRAFTS);
      localStorage.setItem(STORAGE_KEYS.DRAFTS, JSON.stringify(updated));
      return updated;
    } catch (e) {
      console.warn('Failed to save draft:', e);
      return storage.getDrafts();
    }
  },
  
  deleteDraft: (ticketNumber) => {
    try {
      const drafts = storage.getDrafts();
      const updated = drafts.filter(d => d.ticketNumber !== ticketNumber);
      localStorage.setItem(STORAGE_KEYS.DRAFTS, JSON.stringify(updated));
      return updated;
    } catch (e) {
      console.warn('Failed to delete draft:', e);
      return storage.getDrafts();
    }
  },
};

// Create context
const CuratorContext = createContext(null);

/**
 * CuratorProvider
 */
export function CuratorProvider({ children }) {
  // ═══════════════════════════════════════════════════════════════════
  // RAW DATA (fetched once, reused everywhere)
  // ═══════════════════════════════════════════════════════════════════
  const [rawHierarchyData, setRawHierarchyData] = useState({
    nodes: [],
    metadata: null,
    isLoading: false,
    isLoaded: false,
    error: null,
  });
  
  // ═══════════════════════════════════════════════════════════════════
  // HIERARCHY DEFINITION
  // ═══════════════════════════════════════════════════════════════════
  const [hierarchy, setHierarchy] = useState(DEFAULT_HIERARCHY);
  
  // ═══════════════════════════════════════════════════════════════════
  // TRACK (preselections that shift root)
  // ═══════════════════════════════════════════════════════════════════
  const [track, setTrack] = useState({});
  
  // ═══════════════════════════════════════════════════════════════════
  // SUNBURST STATE
  // ═══════════════════════════════════════════════════════════════════
  const [drilldownPath, setDrilldownPath] = useState([]);
  const [currentFocus, setCurrentFocus] = useState(null);
  
  // ═══════════════════════════════════════════════════════════════════
  // CONTEXT MENU (right-click)
  // ═══════════════════════════════════════════════════════════════════
  const [contextMenu, setContextMenu] = useState({
    visible: false,
    position: { x: 0, y: 0 },
    segment: null,
  });
  
  // ═══════════════════════════════════════════════════════════════════
  // SUNBURST VIEW MODE ('sunburst' | 'cases')
  // ═══════════════════════════════════════════════════════════════════
  const [sunburstViewMode, setSunburstViewMode] = useState('sunburst');
  const [selectedCaseForDetail, setSelectedCaseForDetail] = useState(null);
  
  // ═══════════════════════════════════════════════════════════════════
  // CASE LIST
  // ═══════════════════════════════════════════════════════════════════
  const [caseListSource, setCaseListSource] = useState(null);
  const [sampledCases, setSampledCases] = useState([]);
  const [fetchedCases, setFetchedCases] = useState([]);
  const [selectedCaseIds, setSelectedCaseIds] = useState(new Set());
  
  // ═══════════════════════════════════════════════════════════════════
  // BASKET
  // ═══════════════════════════════════════════════════════════════════
  const [basket, setBasket] = useState([]);
  
  // ═══════════════════════════════════════════════════════════════════
  // MODE & TICKET STATE
  // ═══════════════════════════════════════════════════════════════════
  const [mode, setMode] = useState('explore'); // 'explore' | 'create' | 'edit'
  const [selectedTicketId, setSelectedTicketId] = useState(null);
  const [isCreateMode, setIsCreateMode] = useState(false);
  const [generatedTicketNumber, setGeneratedTicketNumber] = useState(null);
  const [loadedTicket, setLoadedTicket] = useState(null);
  
  // Track the initial state of a loaded ticket for dirty comparison
  const [initialTicketState, setInitialTicketState] = useState(null);
  
  // ═══════════════════════════════════════════════════════════════════
  // SAMPLING CONDITIONS
  // ═══════════════════════════════════════════════════════════════════
  const [samplingConditions, setSamplingConditions] = useState([]);
  
  // ═══════════════════════════════════════════════════════════════════
  // TICKET TITLE & DESCRIPTION (for create/edit)
  // ═══════════════════════════════════════════════════════════════════
  const [ticketTitle, setTicketTitle] = useState('');
  const [ticketDescription, setTicketDescription] = useState('');
  
  // ═══════════════════════════════════════════════════════════════════
  // TICKET METADATA (JIRA required fields)
  // ═══════════════════════════════════════════════════════════════════
  const [requestReason, setRequestReason] = useState('');
  const [dataSourceType, setDataSourceType] = useState('');
  const [dateRangeStart, setDateRangeStart] = useState('');
  const [dateRangeEnd, setDateRangeEnd] = useState('');
  const [requestedCompletion, setRequestedCompletion] = useState('');
  const [codingRequired, setCodingRequired] = useState('Yes'); // Default to Yes
  
  // ═══════════════════════════════════════════════════════════════════
  // LOCAL DRAFTS
  // ═══════════════════════════════════════════════════════════════════
  const [localDrafts, setLocalDrafts] = useState(() => storage.getDrafts());
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: effectiveRootLevel (how many levels the track shifts)
  // ═══════════════════════════════════════════════════════════════════
  const effectiveRootLevel = useMemo(() => {
    let level = 0;
    for (const col of hierarchy) {
      if (track[col] && track[col].length > 0) {
        level++;
      } else {
        break; // Only count consecutive tracked levels from the start
      }
    }
    return level;
  }, [hierarchy, track]);
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: filteredData (rawData filtered by track)
  // ═══════════════════════════════════════════════════════════════════
  const filteredData = useMemo(() => {
    if (!rawHierarchyData.nodes || rawHierarchyData.nodes.length === 0) {
      return [];
    }
    
    let data = rawHierarchyData.nodes;
    
    // Apply track filters
    for (const [col, values] of Object.entries(track)) {
      if (values && values.length > 0) {
        data = data.filter(node => {
          const nodeValue = String(node[col] || '').toUpperCase();
          return values.some(v => String(v).toUpperCase() === nodeValue);
        });
      }
    }
    
    return data;
  }, [rawHierarchyData.nodes, track]);
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: displayData (nested tree for D3 sunburst)
  // ═══════════════════════════════════════════════════════════════════
  const displayData = useMemo(() => {
    if (filteredData.length === 0 || hierarchy.length === 0) {
      return { name: 'root', children: [] };
    }
    
    // Get the hierarchy levels that should be displayed (after track)
    const displayHierarchy = hierarchy.slice(effectiveRootLevel);
    
    if (displayHierarchy.length === 0) {
      // All levels are tracked, show leaf data
      const totalCases = filteredData.reduce((sum, n) => sum + (n.case_count || 0), 0);
      return { name: 'root', value: totalCases, children: [] };
    }
    
    // Build nested tree - ONLY set value on LEAF nodes
    // D3's .sum() will calculate parent values from children
    const buildTree = (data, columns, depth = 0) => {
      if (depth >= columns.length) {
        return null;
      }
      
      const column = columns[depth];
      const groups = d3.group(data, d => d[column]);
      const isLeafLevel = depth === columns.length - 1;
      
      const children = [];
      for (const [key, groupData] of groups) {
        // Skip null/undefined values but track them
        if (key === null || key === undefined || key === 'null' || key === 'undefined' || key === '') {
          continue;
        }
        
        // Get preview data from first matching node (if available)
        const firstNode = groupData[0];
        const previewUciList = firstNode?.preview_uci_list || [];
        
        const node = {
          name: String(key),
          column,
          depth,
          previewUciList,
        };
        
        if (isLeafLevel) {
          // ONLY set value on leaf nodes - D3 will sum up to parents
          node.value = groupData.reduce((sum, d) => sum + (d.case_count || 0), 0);
        } else {
          // Recurse for children
          const childTree = buildTree(groupData, columns, depth + 1);
          if (childTree && childTree.length > 0) {
            node.children = childTree;
          } else {
            // No children found, treat as leaf
            node.value = groupData.reduce((sum, d) => sum + (d.case_count || 0), 0);
          }
        }
        
        children.push(node);
      }
      
      // Sort by calculated value (for leaves) or by first child's value estimate
      children.sort((a, b) => {
        const aVal = a.value || (a.children ? a.children.reduce((s, c) => s + (c.value || 0), 0) : 0);
        const bVal = b.value || (b.children ? b.children.reduce((s, c) => s + (c.value || 0), 0) : 0);
        return bVal - aVal;
      });
      
      return children;
    };
    
    const children = buildTree(filteredData, displayHierarchy) || [];
    
    return {
      name: 'root',
      column: null,
      depth: -1,
      children,
    };
  }, [filteredData, hierarchy, effectiveRootLevel]);
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: Global Conditions (filters common to ALL sampling conditions)
  // ═══════════════════════════════════════════════════════════════════
  const { globalConditions, rowConditions } = useMemo(() => {
    if (samplingConditions.length === 0) {
      return { globalConditions: {}, rowConditions: [] };
    }
    
    if (samplingConditions.length === 1) {
      // Single condition - everything stays in the row
      return { 
        globalConditions: {}, 
        rowConditions: samplingConditions.map(c => ({
          ...c,
          displayFilters: c.filters,
        }))
      };
    }
    
    // Find filters that are identical across ALL conditions
    const global = {};
    const firstFilters = samplingConditions[0].filters || {};
    
    for (const [key, value] of Object.entries(firstFilters)) {
      if (!value) continue;
      
      // Check if this key-value is in ALL other conditions
      const isGlobal = samplingConditions.every(c => 
        c.filters && c.filters[key] === value
      );
      
      if (isGlobal) {
        global[key] = value;
      }
    }
    
    // Build row conditions with only varying filters
    const rows = samplingConditions.map(c => {
      const displayFilters = {};
      for (const [key, value] of Object.entries(c.filters || {})) {
        if (!global[key]) {
          displayFilters[key] = value;
        }
      }
      return {
        ...c,
        displayFilters,
      };
    });
    
    return { globalConditions: global, rowConditions: rows };
  }, [samplingConditions]);
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: Service Line for JIRA (from global conditions or first condition)
  // ═══════════════════════════════════════════════════════════════════
  const derivedServiceLine = useMemo(() => {
    // First check global conditions
    if (globalConditions.service_line) {
      return globalConditions.service_line;
    }
    // Otherwise check if all conditions have the same service_line
    if (samplingConditions.length > 0) {
      const firstSL = samplingConditions[0].filters?.service_line;
      if (firstSL && samplingConditions.every(c => c.filters?.service_line === firstSL)) {
        return firstSL;
      }
    }
    return null;
  }, [globalConditions, samplingConditions]);
  
  // ═══════════════════════════════════════════════════════════════════
  // DEBUG: Log data structure changes
  // ═══════════════════════════════════════════════════════════════════
  useEffect(() => {
    console.group('%c📊 CURATOR DATA STRUCTURE', 'color: #9D3BE7; font-weight: bold; font-size: 12px');
    
    console.log('%crawHierarchyData:', 'color: #666; font-weight: bold', {
      nodeCount: rawHierarchyData.nodes?.length || 0,
      isLoaded: rawHierarchyData.isLoaded,
      isLoading: rawHierarchyData.isLoading,
      metadata: rawHierarchyData.metadata,
      sampleNode: rawHierarchyData.nodes?.[0],
    });
    
    console.log('%chierarchy:', 'color: #666; font-weight: bold', hierarchy);
    
    console.log('%ctrack:', 'color: #666; font-weight: bold', track);
    
    console.log('%ceffectiveRootLevel:', 'color: #666; font-weight: bold', effectiveRootLevel);
    
    console.log('%cfilteredData:', 'color: #666; font-weight: bold', {
      nodeCount: filteredData.length,
      totalCases: filteredData.reduce((sum, n) => sum + (n.case_count || 0), 0),
      sampleNode: filteredData[0],
    });
    
    // Calculate total from leaves for display (D3 will do this too with .sum())
    const calcTotal = (node) => {
      if (node.value !== undefined) return node.value;
      if (!node.children) return 0;
      return node.children.reduce((sum, child) => sum + calcTotal(child), 0);
    };
    
    console.log('%cdisplayData:', 'color: #666; font-weight: bold', {
      totalCases: calcTotal(displayData),
      childCount: displayData.children?.length || 0,
      maxDepth: getMaxDepth(displayData),
      structure: summarizeTree(displayData),
      firstChild: displayData.children?.[0],
    });
    
    console.groupEnd();
  }, [rawHierarchyData, hierarchy, track, effectiveRootLevel, filteredData, displayData]);
  
  // Helper: Get max depth of tree
  function getMaxDepth(node, depth = 0) {
    if (!node.children || node.children.length === 0) return depth;
    return Math.max(...node.children.map(c => getMaxDepth(c, depth + 1)));
  }
  
  // Helper: Summarize tree structure
  function summarizeTree(node, depth = 0) {
    if (!node.children || node.children.length === 0) {
      return `${node.name}: ${node.value?.toLocaleString() || 0}`;
    }
    const childSummary = node.children.slice(0, 3).map(c => 
      `${c.name} (${c.value?.toLocaleString() || 0})`
    ).join(', ');
    const more = node.children.length > 3 ? `, +${node.children.length - 3} more` : '';
    return `${node.name}: [${childSummary}${more}]`;
  }
  
  // ═══════════════════════════════════════════════════════════════════
  // COMPUTED: basketSummary
  // ═══════════════════════════════════════════════════════════════════
  const basketSummary = useMemo(() => {
    const healthSystems = new Set();
    const serviceLines = new Set();
    let totalCases = 0;
    
    for (const item of basket) {
      // Get condition filters (new structure)
      const condition = item.condition || {};
      if (condition.health_system_code) healthSystems.add(condition.health_system_code);
      if (condition.service_line) serviceLines.add(condition.service_line);
      
      // Also check cases for additional health systems/service lines
      if (item.cases) {
        for (const c of item.cases) {
          if (c.health_system_code) healthSystems.add(c.health_system_code);
          if (c.service_line) serviceLines.add(c.service_line);
        }
      }
      
      // Fallback to old structure for backwards compatibility
      if (item.health_system_code) healthSystems.add(item.health_system_code);
      if (item.service_line) serviceLines.add(item.service_line);
      
      totalCases += item.sample_count || 0;
    }
    
    return {
      healthSystemCount: healthSystems.size,
      serviceLineCount: serviceLines.size,
      totalCases,
      conditionCount: basket.length,
    };
  }, [basket]);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Raw Data Loading
  // ═══════════════════════════════════════════════════════════════════
  const loadRawHierarchyData = useCallback(async (nodes, metadata) => {
    setRawHierarchyData({
      nodes,
      metadata,
      isLoading: false,
      isLoaded: true,
      error: null,
    });
  }, []);
  
  const setRawDataLoading = useCallback((loading) => {
    setRawHierarchyData(prev => ({ ...prev, isLoading: loading }));
  }, []);
  
  const setRawDataError = useCallback((error) => {
    setRawHierarchyData(prev => ({ ...prev, isLoading: false, error }));
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Hierarchy & Track
  // ═══════════════════════════════════════════════════════════════════
  const updateHierarchy = useCallback((newHierarchy) => {
    setHierarchy(newHierarchy);
    // Clear drilldown when hierarchy changes
    setDrilldownPath([]);
    setCurrentFocus(null);
  }, []);
  
  const updateTrack = useCallback((column, values) => {
    setTrack(prev => {
      if (!values || values.length === 0) {
        const next = { ...prev };
        delete next[column];
        return next;
      }
      return { ...prev, [column]: values };
    });
    // Clear drilldown when track changes
    setDrilldownPath([]);
    setCurrentFocus(null);
  }, []);
  
  const clearTrack = useCallback(() => {
    setTrack({});
    setDrilldownPath([]);
    setCurrentFocus(null);
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Sunburst Navigation
  // ═══════════════════════════════════════════════════════════════════
  const drillDown = useCallback((drillPath) => {
    // drillPath is an array of { column, value, color } for all ancestors
    setDrilldownPath(drillPath);
  }, []);
  
  const drillUp = useCallback(() => {
    setDrilldownPath(prev => prev.slice(0, -1));
  }, []);
  
  const resetDrilldown = useCallback(() => {
    setDrilldownPath([]);
    setCurrentFocus(null);
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Context Menu
  // ═══════════════════════════════════════════════════════════════════
  const showContextMenu = useCallback((segment, position) => {
    setContextMenu({
      visible: true,
      position,
      segment,
    });
  }, []);
  
  const hideContextMenu = useCallback(() => {
    setContextMenu(prev => ({ ...prev, visible: false }));
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Case List
  // ═══════════════════════════════════════════════════════════════════
  const exploreSampleCases = useCallback((segment) => {
    // Use preview_uci_list from the segment (instant, no API call)
    const previewCases = (segment.previewUciList || []).map((uci, idx) => ({
      case_id: uci,
      health_system_code: segment.health_system_code || '—',
      service_line: segment.service_line || '—',
      automation_category: segment.automation_category || '—',
      case_status: '—',
      _isPreview: true,
    }));
    
    setSampledCases(previewCases);
    setFetchedCases([]);
    setCaseListSource({ type: 'sample', segment });
    setSelectedCaseIds(new Set());
    hideContextMenu();
    
    // Switch to cases view in sunburst tile
    setSunburstViewMode('cases');
  }, [hideContextMenu]);
  
  const loadFetchedCases = useCallback((cases, segment) => {
    setFetchedCases(cases);
    setSampledCases([]);
    setCaseListSource({ type: 'fetch', segment });
    setSelectedCaseIds(new Set());
    
    // Switch to cases view in sunburst tile
    setSunburstViewMode('cases');
  }, []);
  
  const clearCaseList = useCallback(() => {
    setSampledCases([]);
    setFetchedCases([]);
    setCaseListSource(null);
    setSelectedCaseIds(new Set());
  }, []);
  
  // Switch back to sunburst view (and reset drilldown to show full hierarchy)
  const switchToSunburstView = useCallback(() => {
    setSunburstViewMode('sunburst');
    // Reset drilldown to show full hierarchy from pre-defined levels
    setDrilldownPath([]);
    setCurrentFocus(null);
  }, []);
  
  // Switch to cases view
  const switchToCasesView = useCallback(() => {
    setSunburstViewMode('cases');
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // FETCH REQUEST (for triggering fetch from Router condition)
  // ═══════════════════════════════════════════════════════════════════
  const [pendingFetchRequest, setPendingFetchRequest] = useState(null);
  const [fetchQueue, setFetchQueue] = useState([]); // Queue for Execute All
  const [isExecutingAll, setIsExecutingAll] = useState(false);
  const [executeAllTotal, setExecuteAllTotal] = useState(0); // Track total conditions for progress
  const [executeAllCompleted, setExecuteAllCompleted] = useState(0); // Track completed conditions
  
  /**
   * Request a fetch for a specific condition (triggered from Router).
   * The Sunburst tile will pick this up and execute the fetch.
   * @param {Object} condition - The sampling condition to fetch for
   * @param {Object} options - Optional settings
   * @param {boolean} options.autoAddToBasket - If true, add fetched cases directly to basket
   */
  const requestFetchForCondition = useCallback((condition, options = {}) => {
    const { autoAddToBasket = false } = options;
    
    // Calculate how many cases we actually need to fetch
    // If condition already has selected_ucis (hand-picked), we only fetch the remaining
    const existingUciCount = condition.selected_ucis?.length || 0;
    const targetCount = condition.case_count || 50;
    const fetchLimit = Math.max(0, targetCount - existingUciCount);
    
    // Build a segment-like object from the condition's filters
    const segment = {
      ...condition.filters,
      value: condition.label || 'Condition',
      count: targetCount,
      limit: fetchLimit, // Only fetch remaining cases (fill up)
      condition_id: condition.condition_id,
      autoAddToBasket, // Pass through to Sunburst
      existingUcis: condition.selected_ucis || [], // Pass existing UCIs to exclude
      // Build ancestorPath from filters for proper labeling
      ancestorPath: Object.entries(condition.filters || {})
        .filter(([_, v]) => v)
        .map(([column, value]) => ({ column, value })),
    };
    
    console.log('%c🔄 FETCH REQUEST FROM ROUTER', 'color: #3b82f6; font-weight: bold', {
      condition,
      segment,
      autoAddToBasket,
      existingUciCount,
      targetCount,
      fetchLimit,
    });
    
    // Skip fetch if no additional cases needed
    if (fetchLimit <= 0) {
      console.log('%c✓ Condition already fulfilled with existing UCIs', 'color: #10b981');
      return;
    }
    
    setPendingFetchRequest({
      segment,
      condition_id: condition.condition_id,
      autoAddToBasket,
      existingUcis: condition.selected_ucis || [],
      requestedAt: Date.now(),
    });
  }, []);
  
  /**
   * Clear the pending fetch request (called by Sunburst after processing)
   * If there's a queue, process the next item
   */
  const clearPendingFetchRequest = useCallback(() => {
    setPendingFetchRequest(null);
    
    // Increment completed counter when a fetch finishes
    setExecuteAllCompleted(prev => prev + 1);
    
    // If executing all, process next in queue
    setFetchQueue(prevQueue => {
      if (prevQueue.length > 0) {
        const [nextCondition, ...remaining] = prevQueue;
        
        // Schedule next fetch (setTimeout to avoid React batching issues)
        setTimeout(() => {
          // Calculate remaining cases to fetch (accounting for existing UCIs)
          const existingUciCount = nextCondition.selected_ucis?.length || 0;
          const targetCount = nextCondition.case_count || 50;
          const fetchLimit = Math.max(0, targetCount - existingUciCount);
          
          const segment = {
            ...nextCondition.filters,
            value: nextCondition.label || 'Condition',
            count: targetCount,
            limit: fetchLimit, // Only fetch remaining cases
            condition_id: nextCondition.condition_id,
            autoAddToBasket: true,
            existingUcis: nextCondition.selected_ucis || [],
            ancestorPath: Object.entries(nextCondition.filters || {})
              .filter(([_, v]) => v)
              .map(([column, value]) => ({ column, value })),
          };
          
          console.log('%c🔄 PROCESSING QUEUE', 'color: #8b5cf6; font-weight: bold', {
            remaining: remaining.length,
            condition: nextCondition,
            existingUciCount,
            fetchLimit,
          });
          
          // If no fetching needed (condition already fulfilled), skip to next
          if (fetchLimit <= 0) {
            console.log('%c✓ Condition already fulfilled, skipping', 'color: #10b981');
            // Recursively clear to process next
            setTimeout(() => clearPendingFetchRequest(), 50);
            return remaining;
          }
          
          setPendingFetchRequest({
            segment,
            condition_id: nextCondition.condition_id,
            autoAddToBasket: true,
            existingUcis: nextCondition.selected_ucis || [],
            requestedAt: Date.now(),
          });
        }, 100);
        
        return remaining;
      } else {
        // Queue empty, done executing all
        console.log('%c✅ EXECUTE ALL COMPLETED', 'color: #10b981; font-weight: bold');
        setIsExecutingAll(false);
        setExecuteAllTotal(0);
        setExecuteAllCompleted(0);
        return [];
      }
    });
  }, []);
  
  /**
   * Execute all conditions - queues them for sequential processing
   * @param {Array} conditions - Array of sampling conditions to execute
   */
  const executeAllConditions = useCallback((conditions) => {
    if (!conditions || conditions.length === 0) return;
    
    console.log('%c🚀 EXECUTE ALL CONDITIONS', 'color: #10b981; font-weight: bold', {
      count: conditions.length,
    });
    
    setIsExecutingAll(true);
    setExecuteAllTotal(conditions.length);
    setExecuteAllCompleted(0);
    
    // Start with first condition, queue the rest
    const [first, ...rest] = conditions;
    setFetchQueue(rest);
    
    // Calculate remaining cases to fetch for first condition (accounting for existing UCIs)
    const existingUciCount = first.selected_ucis?.length || 0;
    const targetCount = first.case_count || 50;
    const fetchLimit = Math.max(0, targetCount - existingUciCount);
    
    // Trigger first fetch
    const segment = {
      ...first.filters,
      value: first.label || 'Condition',
      count: targetCount,
      limit: fetchLimit, // Only fetch remaining cases
      condition_id: first.condition_id,
      autoAddToBasket: true,
      existingUcis: first.selected_ucis || [],
      ancestorPath: Object.entries(first.filters || {})
        .filter(([_, v]) => v)
        .map(([column, value]) => ({ column, value })),
    };
    
    // If first condition already fulfilled, skip to queue processing
    if (fetchLimit <= 0) {
      console.log('%c✓ First condition already fulfilled, skipping', 'color: #10b981');
      setExecuteAllCompleted(1);
      // Process queue
      setTimeout(() => clearPendingFetchRequest(), 50);
      return;
    }
    
    setPendingFetchRequest({
      segment,
      condition_id: first.condition_id,
      autoAddToBasket: true,
      existingUcis: first.selected_ucis || [],
      requestedAt: Date.now(),
    });
  }, [clearPendingFetchRequest]);
  
  // Show case detail modal
  const showCaseDetail = useCallback((caseData) => {
    setSelectedCaseForDetail(caseData);
  }, []);
  
  // Hide case detail modal
  const hideCaseDetail = useCallback(() => {
    setSelectedCaseForDetail(null);
  }, []);
  
  // Get current cases (either sampled or fetched)
  const currentCases = useMemo(() => {
    if (caseListSource?.type === 'sample') return sampledCases;
    if (caseListSource?.type === 'fetch') return fetchedCases;
    return [];
  }, [caseListSource, sampledCases, fetchedCases]);
  
  // Case selection
  const toggleCaseSelection = useCallback((caseId) => {
    setSelectedCaseIds(prev => {
      const next = new Set(prev);
      if (next.has(caseId)) {
        next.delete(caseId);
      } else {
        next.add(caseId);
      }
      return next;
    });
  }, []);
  
  const selectAllCases = useCallback(() => {
    setSelectedCaseIds(new Set(currentCases.map(c => c.case_id)));
  }, [currentCases]);
  
  const deselectAllCases = useCallback(() => {
    setSelectedCaseIds(new Set());
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Basket
  // ═══════════════════════════════════════════════════════════════════
  /**
   * Add item to basket, or merge if an item with same condition_id exists.
   * Merging keeps locked cases and adds new unlocked cases.
   */
  const addToBasket = useCallback((item) => {
    setBasket(prev => {
      // Check if basket already has an item for this condition
      const existingIndex = prev.findIndex(b => b.condition_id === item.condition_id);
      
      if (existingIndex >= 0 && item.condition_id) {
        // Merge into existing basket item
        const existing = prev[existingIndex];
        const existingCases = existing.cases || [];
        const newCases = item.cases || [];
        
        // Keep existing cases, add new ones that aren't duplicates
        const existingCaseIds = new Set(existingCases.map(c => c.case_id || c.uci));
        const casesToAdd = newCases.filter(c => !existingCaseIds.has(c.case_id) && !existingCaseIds.has(c.uci));
        
        const mergedCases = [...existingCases, ...casesToAdd];
        
        console.log('%c🔀 MERGING INTO BASKET ITEM', 'color: #f59e0b; font-weight: bold', {
          condition_id: item.condition_id,
          existingCases: existingCases.length,
          newCases: casesToAdd.length,
          totalCases: mergedCases.length,
        });
        
        const updated = [...prev];
        updated[existingIndex] = {
          ...existing,
          cases: mergedCases,
          sample_count: mergedCases.length,
          mergedAt: new Date().toISOString(),
        };
        return updated;
      }
      
      // No existing item - create new
      const newItem = {
        id: `basket-${Date.now()}-${Math.random().toString(36).slice(2)}`,
        ...item,
        addedAt: new Date().toISOString(),
      };
      return [...prev, newItem];
    });
    
    // Clear selection after adding
    setSelectedCaseIds(new Set());
  }, []);
  
  const removeFromBasket = useCallback((itemId) => {
    setBasket(prev => prev.filter(item => item.id !== itemId));
  }, []);
  
  const clearBasket = useCallback(() => {
    setBasket([]);
  }, []);
  
  /**
   * Toggle lock status of a specific case in a basket item.
   * Locked cases are "hand-picked" and will sync to the sampling condition's selected_ucis.
   */
  const toggleCaseLock = useCallback((basketItemId, caseId) => {
    setBasket(prev => {
      const updated = prev.map(item => {
        if (item.id !== basketItemId) return item;
        
        const updatedCases = (item.cases || []).map(c => {
          if (c.case_id !== caseId) return c;
          return { ...c, locked: !c.locked };
        });
        
        return { ...item, cases: updatedCases };
      });
      
      // Sync locked UCIs to sampling condition
      const basketItem = updated.find(b => b.id === basketItemId);
      if (basketItem?.condition_id) {
        const lockedUcis = (basketItem.cases || [])
          .filter(c => c.locked)
          .map(c => c.case_id);
        
        // Update the sampling condition's selected_ucis
        setSamplingConditions(conditions => 
          conditions.map(c => 
            c.condition_id === basketItem.condition_id 
              ? { ...c, selected_ucis: lockedUcis }
              : c
          )
        );
      }
      
      return updated;
    });
  }, []);
  
  /**
   * Remove a specific case from a basket item.
   * If it was locked, also remove from selected_ucis in the sampling condition.
   */
  const removeCaseFromBasket = useCallback((basketItemId, caseId) => {
    setBasket(prev => {
      const updated = prev.map(item => {
        if (item.id !== basketItemId) return item;
        
        const removedCase = item.cases?.find(c => c.case_id === caseId);
        const updatedCases = (item.cases || []).filter(c => c.case_id !== caseId);
        
        // If no cases left, we'll remove the whole basket item later
        return {
          ...item,
          cases: updatedCases,
          sample_count: updatedCases.length,
        };
      }).filter(item => (item.cases?.length || 0) > 0); // Remove empty basket items
      
      // Get the original item to check condition_id
      const originalItem = prev.find(b => b.id === basketItemId);
      if (originalItem?.condition_id) {
        const basketItem = updated.find(b => b.id === basketItemId);
        if (basketItem) {
          const lockedUcis = (basketItem.cases || [])
            .filter(c => c.locked)
            .map(c => c.case_id);
          
          // Update the sampling condition's selected_ucis
          setSamplingConditions(conditions => 
            conditions.map(c => 
              c.condition_id === originalItem.condition_id 
                ? { ...c, selected_ucis: lockedUcis }
                : c
            )
          );
        }
      }
      
      return updated;
    });
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Mode
  // ═══════════════════════════════════════════════════════════════════
  const switchToExploreMode = useCallback(() => {
    setMode('explore');
    setSelectedTicketId(null);
    setIsCreateMode(false);
    setGeneratedTicketNumber(null);
  }, []);
  
  const switchToTicketMode = useCallback((ticketId) => {
    setMode('edit');
    setSelectedTicketId(ticketId);
    setIsCreateMode(false);
    setGeneratedTicketNumber(null);
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Create Mode
  // ═══════════════════════════════════════════════════════════════════
  const enterCreateMode = useCallback((restoreSession = true) => {
    setMode('create');
    setIsCreateMode(true);
    setGeneratedTicketNumber(null); // Will use computed nextTicketNumber from UI
    setSelectedTicketId(null);
    setLoadedTicket(null);
    
    // Try to restore session (auto-saved work in progress)
    if (restoreSession) {
      const session = storage.getSession();
      if (session) {
        setTicketDescription(session.description || '');
        setTicketTitle(session.title || '');
        setSamplingConditions(session.conditions || []);
        setRequestReason(session.requestReason || '');
        setDataSourceType(session.dataSourceType || '');
        setDateRangeStart(session.dateRangeStart || '');
        setDateRangeEnd(session.dateRangeEnd || '');
        console.log('%c🎫 CREATE MODE (session restored)', 'color: #10b981; font-weight: bold', session);
      } else {
        // Fresh create mode
        setTicketTitle('');
        setTicketDescription('');
        setSamplingConditions([]);
        setRequestReason('');
        setDataSourceType('');
        setDateRangeStart('');
        setDateRangeEnd('');
        console.log('%c🎫 CREATE MODE (fresh)', 'color: #10b981; font-weight: bold');
      }
    } else {
      // Don't restore - start fresh
      setTicketTitle('');
      setTicketDescription('');
      setSamplingConditions([]);
      setRequestReason('');
      setDataSourceType('');
      setDateRangeStart('');
      setDateRangeEnd('');
      console.log('%c🎫 CREATE MODE (fresh)', 'color: #10b981; font-weight: bold');
    }
  }, []);
  
  // Update the generated ticket number (e.g., when saving draft or locking in number)
  const setNextTicketNumber = useCallback((ticketKey) => {
    if (isCreateMode) {
      setGeneratedTicketNumber(ticketKey);
      console.log('%c🎫 TICKET NUMBER SET', 'color: #10b981; font-weight: bold', ticketKey);
    }
  }, [isCreateMode]);
  
  const exitCreateMode = useCallback(() => {
    setMode('explore');
    setIsCreateMode(false);
    setGeneratedTicketNumber(null);
    setTicketTitle('');
    setTicketDescription('');
    setSamplingConditions([]);
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Session Auto-Save (NOT shown in Load list)
  // ═══════════════════════════════════════════════════════════════════
  const autoSaveSession = useCallback(() => {
    // Save current work to session storage (auto-restored when switching tabs)
    // This does NOT add to the Load list - just preserves work in progress
    const session = {
      title: ticketTitle,
      description: ticketDescription,
      conditions: samplingConditions,
      requestReason,
      dataSourceType,
      dateRangeStart,
      dateRangeEnd,
      savedAt: new Date().toISOString(),
    };
    
    storage.saveSession(session);
    console.log('%c💾 SESSION SAVED', 'color: #6b7280; font-weight: bold');
    return session;
  }, [ticketTitle, ticketDescription, samplingConditions, requestReason, dataSourceType, dateRangeStart, dateRangeEnd]);
  
  const restoreSession = useCallback(() => {
    const session = storage.getSession();
    if (session) {
      setTicketTitle(session.title || '');
      setTicketDescription(session.description || '');
      setSamplingConditions(session.conditions || []);
      setRequestReason(session.requestReason || '');
      setDataSourceType(session.dataSourceType || '');
      setDateRangeStart(session.dateRangeStart || '');
      setDateRangeEnd(session.dateRangeEnd || '');
      console.log('%c📂 SESSION RESTORED', 'color: #6b7280; font-weight: bold', session);
      return true;
    }
    return false;
  }, []);
  
  const clearSession = useCallback(() => {
    storage.clearSession();
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Draft Management (SHOWN in Load list)
  // ═══════════════════════════════════════════════════════════════════
  const saveAsDraft = useCallback((ticketNumber) => {
    // Explicitly save as draft - this WILL appear in the Load list
    const draft = {
      ticketNumber: ticketNumber,
      title: ticketTitle,
      summary: ticketTitle || `Draft - ${ticketNumber}`,
      description: ticketDescription,
      conditions: samplingConditions,
      requestReason,
      dataSourceType,
      dateRangeStart,
      dateRangeEnd,
      savedAt: new Date().toISOString(),
      isLocalDraft: true,
    };
    
    const updatedDrafts = storage.saveDraft(draft);
    setLocalDrafts(updatedDrafts);
    
    // Also clear session since we've saved explicitly
    storage.clearSession();
    
    console.log('%c💾 DRAFT SAVED', 'color: #f97316; font-weight: bold', draft);
    return draft;
  }, [ticketTitle, ticketDescription, samplingConditions, requestReason, dataSourceType, dateRangeStart, dateRangeEnd]);
  
  const loadDraft = useCallback((draft) => {
    setMode('create');
    setIsCreateMode(true);
    setGeneratedTicketNumber(draft.ticketNumber);
    setTicketTitle(draft.title || draft.summary || '');
    setTicketDescription(draft.description || '');
    setSamplingConditions(draft.conditions || []);
    setRequestReason(draft.requestReason || '');
    setDataSourceType(draft.dataSourceType || '');
    setDateRangeStart(draft.dateRangeStart || '');
    setDateRangeEnd(draft.dateRangeEnd || '');
    setSelectedTicketId(null);
    setLoadedTicket(null);
    
    console.log('%c📂 DRAFT LOADED', 'color: #f97316; font-weight: bold', draft);
  }, []);
  
  const deleteDraft = useCallback((ticketNumber) => {
    const updatedDrafts = storage.deleteDraft(ticketNumber);
    setLocalDrafts(updatedDrafts);
    
    console.log('%c🗑️ DRAFT DELETED', 'color: #ef4444; font-weight: bold', { ticketNumber });
  }, []);
  
  /**
   * Mark the current state as saved.
   * Updates initialTicketState to match current values, so isDirty becomes false.
   * Call this after successfully saving to JIRA.
   */
  const markAsSaved = useCallback(() => {
    const currentState = {
      title: ticketTitle,
      description: ticketDescription,
      requestReason,
      dataSourceType,
      dateRangeStart,
      dateRangeEnd,
      requestedCompletion,
      codingRequired,
      conditionsJson: JSON.stringify(samplingConditions.map(c => ({
        condition_id: c.condition_id,
        filters: c.filters,
        case_count: c.case_count,
        selected_ucis: c.selected_ucis,
      }))),
    };
    setInitialTicketState(currentState);
    console.log('%c✅ STATE MARKED AS SAVED', 'color: #10b981; font-weight: bold', currentState);
  }, [ticketTitle, ticketDescription, requestReason, dataSourceType, dateRangeStart, dateRangeEnd, requestedCompletion, codingRequired, samplingConditions]);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Sampling Conditions
  // ═══════════════════════════════════════════════════════════════════
  const addSamplingCondition = useCallback((filters, caseCount = 50, label = null) => {
    // Auto-increment condition_id based on current conditions
    const nextConditionId = samplingConditions.length > 0
      ? Math.max(...samplingConditions.map(c => c.condition_id || 0)) + 1
      : 1;
    
    // Build label from filters if not provided
    const autoLabel = label || Object.entries(filters)
      .filter(([_, v]) => v)
      .map(([k, v]) => `${k.split('_').map(w => w[0].toUpperCase()).join('')}:${v}`)
      .join(' / ');
    
    const newCondition = {
      condition_id: nextConditionId,
      filters,
      case_count: caseCount,
      selected_ucis: [],
      label: autoLabel,
    };
    
    setSamplingConditions(prev => [...prev, newCondition]);
    console.log('%c➕ SAMPLING CONDITION ADDED', 'color: #8b5cf6; font-weight: bold', newCondition);
    
    return newCondition;
  }, [samplingConditions]);
  
  const removeSamplingCondition = useCallback((conditionId) => {
    setSamplingConditions(prev => prev.filter(c => c.condition_id !== conditionId));
    console.log('%c➖ SAMPLING CONDITION REMOVED', 'color: #ef4444; font-weight: bold', { conditionId });
  }, []);
  
  const updateSamplingConditionCount = useCallback((conditionId, caseCount) => {
    setSamplingConditions(prev => prev.map(c => 
      c.condition_id === conditionId ? { ...c, case_count: caseCount } : c
    ));
  }, []);
  
  const updateSamplingConditionFilter = useCallback((conditionId, filterKey, filterValue) => {
    setSamplingConditions(prev => prev.map(c => {
      if (c.condition_id !== conditionId) return c;
      const newFilters = { ...c.filters, [filterKey]: filterValue };
      // Rebuild label
      const newLabel = Object.entries(newFilters)
        .filter(([_, v]) => v)
        .map(([k, v]) => `${k.split('_').map(w => w[0].toUpperCase()).join('')}:${v}`)
        .join(' / ');
      return { ...c, filters: newFilters, label: newLabel };
    }));
  }, []);
  
  const clearSamplingConditions = useCallback(() => {
    setSamplingConditions([]);
  }, []);
  
  /**
   * Update the selected_ucis (locked cases) for a sampling condition.
   */
  const updateSamplingConditionUcis = useCallback((conditionId, ucis) => {
    setSamplingConditions(prev => prev.map(c => 
      c.condition_id === conditionId ? { ...c, selected_ucis: ucis } : c
    ));
  }, []);
  
  /**
   * Add hand-picked cases directly as a new sampling condition.
   * Creates both the condition and the basket item in sync.
   * @param {Array} cases - Array of case objects to add
   * @param {Object} filters - Filter criteria for the condition
   * @param {number} targetCount - Total target case count (can be more than hand-picked count)
   * @returns {Object} { condition, basketItem }
   */
  const addHandpickedCases = useCallback((cases, filters, targetCount = null) => {
    // Create condition with hand-picked cases as locked
    const count = targetCount || cases.length;
    const lockedUcis = cases.map(c => c.case_id);
    
    // Auto-increment condition_id
    const nextConditionId = samplingConditions.length > 0
      ? Math.max(...samplingConditions.map(c => c.condition_id || 0)) + 1
      : 1;
    
    // Build label from filters
    const autoLabel = Object.entries(filters || {})
      .filter(([_, v]) => v)
      .map(([k, v]) => `${k.split('_').map(w => w[0].toUpperCase()).join('')}:${v}`)
      .join(' / ');
    
    const newCondition = {
      condition_id: nextConditionId,
      filters,
      case_count: count,
      selected_ucis: lockedUcis,
      label: autoLabel || 'Hand-picked',
    };
    
    setSamplingConditions(prev => [...prev, newCondition]);
    
    // Create basket item with locked cases
    const casesWithLock = cases.map(c => ({ ...c, locked: true }));
    const basketItem = {
      id: `basket-${Date.now()}-${Math.random().toString(36).slice(2)}`,
      condition_id: nextConditionId,
      conditionLabel: autoLabel || 'Hand-picked',
      condition: filters,
      cases: casesWithLock,
      sample_count: cases.length,
      addedAt: new Date().toISOString(),
    };
    
    setBasket(prev => [...prev, basketItem]);
    
    console.log('%c✋ HAND-PICKED CASES ADDED', 'color: #d97706; font-weight: bold', {
      condition: newCondition,
      basketItem,
    });
    
    return { condition: newCondition, basketItem };
  }, [samplingConditions]);
  
  // ═══════════════════════════════════════════════════════════════════
  // ACTIONS: Load Ticket
  // ═══════════════════════════════════════════════════════════════════
  const loadTicket = useCallback((ticket) => {
    setMode('edit');
    setIsCreateMode(false);
    setGeneratedTicketNumber(null);
    setSelectedTicketId(ticket.ticket_id);
    setLoadedTicket(ticket);
    
    // CLEAR THE BASKET when loading a new ticket
    setBasket([]);
    
    // Parse ticket fields
    // When fetching full ticket, custom fields are in all_fields
    // Otherwise they might be in fields or directly on ticket
    const fields = ticket.all_fields || ticket.fields || ticket;
    
    console.log('%c📦 PARSING TICKET', 'color: #3b82f6; font-weight: bold', {
      ticket_id: ticket.ticket_id,
      hasAllFields: !!ticket.all_fields,
      hasFields: !!ticket.fields,
      customfield_11428: fields.customfield_11428,
      customfield_11430: fields.customfield_11430,
    });
    
    // Title/Summary (single line)
    const titleText = ticket.summary || fields.summary || '';
    setTicketTitle(titleText);
    
    // Description (multiline)
    const description = ticket.description || fields.description || '';
    // Handle ADF (Atlassian Document Format) - extract text content
    const descriptionText = typeof description === 'object' 
      ? (description.content?.map(block => 
          block.content?.map(c => c.text).join('') || ''
        ).join('\n') || '')
      : description;
    setTicketDescription(descriptionText);
    
    // Request Reason (customfield_11428) - select field
    const requestReasonField = fields.customfield_11428;
    const requestReasonValue = requestReasonField?.value || requestReasonField || '';
    setRequestReason(requestReasonValue);
    
    // Data Source Type (customfield_11430) - select field
    const dataSourceField = fields.customfield_11430;
    const dataSourceValue = dataSourceField?.value || dataSourceField || '';
    setDataSourceType(dataSourceValue);
    
    // Date Range Start (customfield_11424) - YYYY-MM-DD format
    const dateStartField = fields.customfield_11424;
    setDateRangeStart(dateStartField || '');
    
    // Date Range End (customfield_11425)
    const dateEndField = fields.customfield_11425;
    setDateRangeEnd(dateEndField || '');
    
    // Requested Completion (customfield_10265)
    const requestedCompletionField = fields.customfield_10265;
    setRequestedCompletion(requestedCompletionField || '');
    
    // Coding Required (customfield_11523) - select field
    const codingRequiredField = fields.customfield_11523;
    const codingRequiredValue = codingRequiredField?.value || codingRequiredField || 'Yes';
    setCodingRequired(codingRequiredValue);
    
    // Data Set Filters / Sampling Conditions (customfield_11431)
    // This can be a JSON string containing our structured conditions
    const dataSetFilters = fields.customfield_11431;
    let parsedConditions = [];
    
    if (dataSetFilters) {
      try {
        // Try to parse as JSON (our structured format)
        let filterContent = dataSetFilters;
        
        // Handle ADF format - extract code block content
        if (typeof filterContent === 'object' && filterContent.content) {
          filterContent = filterContent.content
            .filter(block => block.type === 'codeBlock')
            .map(block => block.content?.map(c => c.text).join('') || '')
            .join('') || '';
        }
        
        // Try to parse as JSON
        if (typeof filterContent === 'string' && filterContent.trim().startsWith('{')) {
          const parsed = JSON.parse(filterContent);
          if (parsed.conditions && Array.isArray(parsed.conditions)) {
            parsedConditions = parsed.conditions.map((c, idx) => ({
              condition_id: c.condition_id || idx + 1,
              filters: c.hierarchy || c.filters || {},
              case_count: c.total_cases || c.case_count || 50,
              selected_ucis: c.selected_ucis || [],
              label: c.label || Object.entries(c.hierarchy || c.filters || {})
                .filter(([_, v]) => v)
                .map(([k, v]) => `${k}:${v}`)
                .join(' / '),
            }));
          }
        }
      } catch (e) {
        console.warn('Could not parse Data Set Filters as JSON:', e);
        // Keep as empty - user can add conditions manually
      }
    }
    
    setSamplingConditions(parsedConditions);
    
    // Store initial state for dirty comparison
    // This allows us to track if user has made changes to the loaded ticket
    const initialState = {
      title: titleText,
      description: descriptionText,
      requestReason: requestReasonValue,
      dataSourceType: dataSourceValue,
      dateRangeStart: dateStartField || '',
      dateRangeEnd: dateEndField || '',
      requestedCompletion: requestedCompletionField || '',
      codingRequired: codingRequiredValue,
      // Store a serialized version of conditions for comparison
      conditionsJson: JSON.stringify(parsedConditions.map(c => ({
        condition_id: c.condition_id,
        filters: c.filters,
        case_count: c.case_count,
        selected_ucis: c.selected_ucis,
      }))),
    };
    setInitialTicketState(initialState);
    
    // Pre-populate the basket with any existing UCIs from the conditions
    // This allows users to see what cases are already locked/selected
    const basketItems = parsedConditions
      .filter(c => c.selected_ucis && c.selected_ucis.length > 0)
      .map(c => ({
        id: `basket-${c.condition_id}-${Date.now()}`,
        condition_id: c.condition_id,
        conditionLabel: c.label,
        sample_count: c.selected_ucis.length,
        // Create case objects from UCIs - they'll be "locked" hand-picked cases
        cases: c.selected_ucis.map(uci => ({
          uci: uci,
          case_id: uci, // Use UCI as case_id if that's all we have
          locked: true, // These are hand-picked cases
          health_system_code: '',
          service_line: '',
        })),
      }));
    
    if (basketItems.length > 0) {
      setBasket(basketItems);
    }
    
    console.log('%c📂 TICKET LOADED', 'color: #3b82f6; font-weight: bold', {
      ticket_id: ticket.ticket_id,
      description: descriptionText,
      requestReason: requestReasonValue,
      dataSourceType: dataSourceValue,
      dateRange: [dateStartField, dateEndField],
      conditions: parsedConditions.length,
      basketItems: basketItems.length,
      initialState,
    });
  }, []);
  
  // ═══════════════════════════════════════════════════════════════════
  // BUILD: Sampling Conditions JSON for JIRA
  // ═══════════════════════════════════════════════════════════════════
  /**
   * Build the JSON structure for JIRA's customfield_11431 (Data Set Filters).
   * This structure is designed to be:
   * 1. Complete enough to reconstruct the ticket/conditions exactly
   * 2. Simple with auto-incrementing condition_id
   * 3. Compatible with future UCIs selection
   * 
   * @param {string} createdBy - User email (optional, will use default if not provided)
   * @returns {Object} JSON structure for JIRA
   */
  const buildSamplingConditionsJson = useCallback((createdBy = '') => {
    // Calculate total cases
    const totalCases = samplingConditions.reduce((sum, c) => sum + (c.case_count || 0), 0);
    
    // Clean conditions for JIRA (remove label, keep core fields)
    const cleanConditions = samplingConditions.map(c => ({
      condition_id: c.condition_id,
      filters: c.filters,
      case_count: c.case_count,
      selected_ucis: c.selected_ucis || [],
    }));
    
    return {
      version: '1.0',
      source: 'argus-curator',
      created_by: createdBy,
      hierarchy: hierarchy,
      global_conditions: globalConditions,
      date_range: {
        start: dateRangeStart || null,
        end: dateRangeEnd || null,
      },
      conditions: cleanConditions,
      total_cases: totalCases,
    };
  }, [samplingConditions, hierarchy, globalConditions, dateRangeStart, dateRangeEnd]);
  
  /**
   * Build the full JIRA ticket payload with all required fields.
   * @returns {Object} Full payload for POST /api/curator/jira/tickets
   */
  const buildJiraTicketPayload = useCallback((createdBy = '') => {
    const totalCases = samplingConditions.reduce((sum, c) => sum + (c.case_count || 0), 0);
    
    return {
      project: 'DSRC',
      summary: ticketTitle || 'Data Sourcing Request',
      description: ticketDescription,
      // Required JIRA fields
      request_reason: requestReason,
      data_source_type: dataSourceType,
      date_range_start: dateRangeStart,
      date_range_end: dateRangeEnd,
      requested_completion: requestedCompletion,
      coding_required: codingRequired,
      case_count_requested: totalCases,
      service_line: derivedServiceLine,
      // Sampling conditions JSON
      sampling_conditions: buildSamplingConditionsJson(createdBy),
    };
  }, [
    ticketTitle,
    ticketDescription, 
    requestReason, 
    dataSourceType, 
    dateRangeStart, 
    dateRangeEnd, 
    requestedCompletion, 
    codingRequired, 
    samplingConditions, 
    derivedServiceLine,
    buildSamplingConditionsJson,
  ]);
  
  // ═══════════════════════════════════════════════════════════════════
  // CONTEXT VALUE
  // ═══════════════════════════════════════════════════════════════════
  const value = useMemo(() => ({
    // Raw data
    rawHierarchyData,
    loadRawHierarchyData,
    setRawDataLoading,
    setRawDataError,
    
    // Hierarchy
    hierarchy,
    updateHierarchy,
    
    // Track
    track,
    updateTrack,
    clearTrack,
    effectiveRootLevel,
    
    // Computed data
    filteredData,
    displayData,
    
    // Sunburst navigation
    drilldownPath,
    currentFocus,
    setCurrentFocus,
    drillDown,
    drillUp,
    resetDrilldown,
    
    // Context menu
    contextMenu,
    showContextMenu,
    hideContextMenu,
    
    // Case list
    caseListSource,
    currentCases,
    sampledCases,
    fetchedCases,
    exploreSampleCases,
    loadFetchedCases,
    clearCaseList,
    selectedCaseIds,
    toggleCaseSelection,
    selectAllCases,
    deselectAllCases,
    
    // Sunburst view mode
    sunburstViewMode,
    switchToSunburstView,
    switchToCasesView,
    
    // Fetch requests (from Router to Sunburst)
    pendingFetchRequest,
    requestFetchForCondition,
    clearPendingFetchRequest,
    executeAllConditions,
    isExecutingAll,
    fetchQueue,
    executeAllTotal,
    executeAllCompleted,
    
    // Case detail modal
    selectedCaseForDetail,
    showCaseDetail,
    hideCaseDetail,
    
    // Basket
    basket,
    basketSummary,
    addToBasket,
    removeFromBasket,
    clearBasket,
    toggleCaseLock,
    removeCaseFromBasket,
    
    // Mode
    mode,
    selectedTicketId,
    switchToExploreMode,
    switchToTicketMode,
    
    // Create mode
    isCreateMode,
    generatedTicketNumber,
    enterCreateMode,
    exitCreateMode,
    setNextTicketNumber,
    
    // Loaded ticket
    loadedTicket,
    loadTicket,
    initialTicketState,
    
    // Ticket title & description
    ticketTitle,
    setTicketTitle,
    ticketDescription,
    setTicketDescription,
    
    // Ticket metadata (JIRA fields)
    requestReason,
    setRequestReason,
    dataSourceType,
    setDataSourceType,
    dateRangeStart,
    setDateRangeStart,
    dateRangeEnd,
    setDateRangeEnd,
    requestedCompletion,
    setRequestedCompletion,
    codingRequired,
    setCodingRequired,
    
    // Sampling conditions
    samplingConditions,
    addSamplingCondition,
    removeSamplingCondition,
    updateSamplingConditionCount,
    updateSamplingConditionFilter,
    updateSamplingConditionUcis,
    clearSamplingConditions,
    addHandpickedCases,
    
    // Global/row conditions (computed)
    globalConditions,
    rowConditions,
    derivedServiceLine,
    
    // JIRA payload builders
    buildSamplingConditionsJson,
    buildJiraTicketPayload,
    
    // Session (auto-save, not in Load list)
    autoSaveSession,
    restoreSession,
    clearSession,
    
    // Drafts (explicit save, shown in Load list)
    localDrafts,
    saveAsDraft,
    loadDraft,
    deleteDraft,
    markAsSaved,
  }), [
    rawHierarchyData,
    loadRawHierarchyData,
    setRawDataLoading,
    setRawDataError,
    hierarchy,
    updateHierarchy,
    track,
    updateTrack,
    clearTrack,
    effectiveRootLevel,
    filteredData,
    displayData,
    drilldownPath,
    currentFocus,
    drillDown,
    drillUp,
    resetDrilldown,
    contextMenu,
    showContextMenu,
    hideContextMenu,
    caseListSource,
    currentCases,
    sampledCases,
    fetchedCases,
    exploreSampleCases,
    loadFetchedCases,
    clearCaseList,
    selectedCaseIds,
    toggleCaseSelection,
    selectAllCases,
    deselectAllCases,
    sunburstViewMode,
    switchToSunburstView,
    switchToCasesView,
    pendingFetchRequest,
    requestFetchForCondition,
    clearPendingFetchRequest,
    executeAllConditions,
    isExecutingAll,
    fetchQueue,
    executeAllTotal,
    executeAllCompleted,
    selectedCaseForDetail,
    showCaseDetail,
    hideCaseDetail,
    basket,
    basketSummary,
    addToBasket,
    removeFromBasket,
    clearBasket,
    toggleCaseLock,
    removeCaseFromBasket,
    mode,
    selectedTicketId,
    switchToExploreMode,
    switchToTicketMode,
    isCreateMode,
    generatedTicketNumber,
    enterCreateMode,
    exitCreateMode,
    setNextTicketNumber,
    loadedTicket,
    loadTicket,
    initialTicketState,
    ticketTitle,
    ticketDescription,
    requestReason,
    dataSourceType,
    dateRangeStart,
    dateRangeEnd,
    requestedCompletion,
    codingRequired,
    samplingConditions,
    addSamplingCondition,
    removeSamplingCondition,
    updateSamplingConditionCount,
    updateSamplingConditionFilter,
    updateSamplingConditionUcis,
    clearSamplingConditions,
    addHandpickedCases,
    globalConditions,
    rowConditions,
    derivedServiceLine,
    buildSamplingConditionsJson,
    buildJiraTicketPayload,
    autoSaveSession,
    restoreSession,
    clearSession,
    localDrafts,
    saveAsDraft,
    loadDraft,
    deleteDraft,
    markAsSaved,
  ]);
  
  return (
    <CuratorContext.Provider value={value}>
      {children}
    </CuratorContext.Provider>
  );
}

/**
 * Hook to use CuratorContext
 */
export function useCurator() {
  const context = useContext(CuratorContext);
  if (!context) {
    throw new Error('useCurator must be used within a CuratorProvider');
  }
  return context;
}

export default CuratorContext;
