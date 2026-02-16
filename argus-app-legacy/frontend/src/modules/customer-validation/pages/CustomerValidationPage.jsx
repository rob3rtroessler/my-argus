// CustomerValidationPage - Customer Validation module with fixed layout
// 2 components: Explorer (left 50%), CaseList (right 50%)
// 
// Supports multiple data sources via rule_id selection.

import React, { useState, useCallback, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';

// Context - reuse from coding-quality
import { CaseFilterProvider } from '@/modules/coding-quality/context/CaseFilterContext';

// Layout
import GridContainer from '@/components/layout/GridContainer';

// Components
import ValidationExplorerTile from '../components/ValidationExplorerTile';
import ValidationCaseListTile from '../components/ValidationCaseListTile';
import DataSourceModal from '../components/DataSourceModal';

// Data fetching
import { useValidationCases } from '../api/queries';
import { processCases } from '@/modules/coding-quality/utils/dataProcessor';

// Storage key for selected source
const SOURCE_STORAGE_KEY = 'argus_validation_source';

// Default tile configurations
const DEFAULT_TILES = [
  {
    id: 'cv_explorer_01',
    type: 'explorer',
    title: 'Validation Explorer',
  },
  {
    id: 'cv_case_list_01',
    type: 'case_list',
    title: 'Validation Case List',
  },
];

// Default layouts - Explorer on LEFT, CaseList on RIGHT (50/50 split)
// Using 12 columns, 30px row height
const DEFAULT_LAYOUTS = {
  lg: [
    { i: 'cv_explorer_01', x: 0, y: 0, w: 6, h: 24 },      // Left half, full height
    { i: 'cv_case_list_01', x: 6, y: 0, w: 6, h: 24 },    // Right half, full height
  ],
  md: [
    { i: 'cv_explorer_01', x: 0, y: 0, w: 5, h: 24 },
    { i: 'cv_case_list_01', x: 5, y: 0, w: 5, h: 24 },
  ],
  sm: [
    { i: 'cv_explorer_01', x: 0, y: 0, w: 6, h: 12 },     // Stack on small screens
    { i: 'cv_case_list_01', x: 0, y: 12, w: 6, h: 12 },
  ],
};

// Fixed connections: Explorer → CaseList
const DEFAULT_CONNECTIONS = {
  'cv_case_list_01': ['cv_explorer_01'],
};

// Storage keys
const LAYOUT_STORAGE_KEY = 'argus_layout_customer_validation';
const TILES_STORAGE_KEY = 'argus_tiles_customer_validation';

// Force reset layouts if version changes
const LAYOUT_VERSION = 'v1';

/**
 * Error boundary for the page
 */
class ErrorBoundary extends React.Component {
  state = { hasError: false, error: null };

  static getDerivedStateFromError(error) {
    return { hasError: true, error };
  }

  componentDidCatch(error, errorInfo) {
    console.error('Uncaught error in CustomerValidationPage:', error, errorInfo);
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="d-flex align-items-center justify-content-center h-100">
          <div className="text-center">
            <i className="bi bi-exclamation-triangle text-warning" style={{ fontSize: '3rem' }}></i>
            <h4 className="mt-3">Something went wrong</h4>
            <p className="text-muted">{this.state.error?.message}</p>
            <button 
              className="btn btn-primary"
              onClick={() => window.location.reload()}
            >
              Reload Page
            </button>
          </div>
        </div>
      );
    }
    return this.props.children;
  }
}

/**
 * Page content with grid layout
 */
const PageContent = ({ isEditMode }) => {
  // Selected data source (rule_id) - persisted in localStorage
  const [selectedSource, setSelectedSource] = useState(() => {
    try {
      return localStorage.getItem(SOURCE_STORAGE_KEY) || null;
    } catch {
      return null;
    }
  });
  
  // Modal state
  const [showSourceModal, setShowSourceModal] = useState(false);
  
  // Persist selected source
  useEffect(() => {
    if (selectedSource) {
      localStorage.setItem(SOURCE_STORAGE_KEY, selectedSource);
    } else {
      localStorage.removeItem(SOURCE_STORAGE_KEY);
    }
  }, [selectedSource]);

  // Fetch validation cases (filtered by selected source if set)
  const { data: rawCases, isLoading: casesLoading } = useValidationCases(selectedSource);
  
  // Process cases (same processing as coding-quality)
  const cases = useMemo(() => {
    if (!rawCases) return null;
    return processCases(rawCases);
  }, [rawCases]);

  // Check version once and reset if needed
  const shouldResetStorage = (() => {
    const savedVersion = localStorage.getItem(`${LAYOUT_STORAGE_KEY}_version`);
    if (savedVersion !== LAYOUT_VERSION) {
      localStorage.setItem(`${LAYOUT_STORAGE_KEY}_version`, LAYOUT_VERSION);
      localStorage.removeItem(LAYOUT_STORAGE_KEY);
      localStorage.removeItem(TILES_STORAGE_KEY);
      return true;
    }
    return false;
  })();

  // Load saved layouts from localStorage
  const [layouts, setLayouts] = useState(() => {
    if (shouldResetStorage) return DEFAULT_LAYOUTS;
    try {
      const saved = localStorage.getItem(LAYOUT_STORAGE_KEY);
      return saved ? JSON.parse(saved) : DEFAULT_LAYOUTS;
    } catch {
      return DEFAULT_LAYOUTS;
    }
  });

  // Load saved tiles from localStorage
  const [tiles, setTiles] = useState(() => {
    if (shouldResetStorage) return DEFAULT_TILES;
    try {
      const saved = localStorage.getItem(TILES_STORAGE_KEY);
      return saved ? JSON.parse(saved) : DEFAULT_TILES;
    } catch {
      return DEFAULT_TILES;
    }
  });

  // Save layouts to localStorage
  useEffect(() => {
    localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(layouts));
  }, [layouts]);

  // Save tiles to localStorage
  useEffect(() => {
    localStorage.setItem(TILES_STORAGE_KEY, JSON.stringify(tiles));
  }, [tiles]);

  // Handle layout changes
  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    setLayouts(allLayouts);
  }, []);

  // Render tile by type
  const renderTile = useCallback((tile) => {
    const commonProps = {
      id: tile.id,
      title: tile.title,
      isEditMode,
    };

    switch (tile.type) {
      case 'explorer':
        return (
          <ValidationExplorerTile 
            key={tile.id} 
            {...commonProps} 
            cases={cases} 
            casesLoading={casesLoading}
            selectedSource={selectedSource}
            onOpenSourceModal={() => setShowSourceModal(true)}
          />
        );
      case 'case_list':
        return (
          <ValidationCaseListTile 
            key={tile.id} 
            {...commonProps} 
            cases={cases} 
            casesLoading={casesLoading} 
          />
        );
      default:
        return (
          <div key={tile.id} className="p-3 text-muted">
            Unknown tile type: {tile.type}
          </div>
        );
    }
  }, [isEditMode, cases, casesLoading, selectedSource]);

  return (
    <div className="h-100 overflow-auto" style={{ backgroundColor: 'var(--bg)' }}>
      <GridContainer
        layoutId="customer_validation"
        layouts={layouts}
        onLayoutChange={handleLayoutChange}
        isEditMode={isEditMode}
      >
        {tiles.map((tile) => (
          <div key={tile.id} className="tile-wrapper">
            {renderTile(tile)}
          </div>
        ))}
      </GridContainer>
      
      {/* Data Source Selection Modal */}
      <DataSourceModal
        show={showSourceModal}
        onHide={() => setShowSourceModal(false)}
        onSelect={setSelectedSource}
        currentSource={selectedSource}
      />
    </div>
  );
};

/**
 * Main Customer Validation Page
 */
const CustomerValidationPage = () => {
  const { isEditMode } = useOutletContext();

  return (
    <ErrorBoundary>
      <CaseFilterProvider initialConnections={DEFAULT_CONNECTIONS}>
        <PageContent isEditMode={isEditMode} />
      </CaseFilterProvider>
    </ErrorBoundary>
  );
};

export default CustomerValidationPage;

