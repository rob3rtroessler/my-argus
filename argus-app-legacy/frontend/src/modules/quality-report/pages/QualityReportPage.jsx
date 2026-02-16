// QualityReportPage - Quality Report module with GridContainer layout
// 3 components: Report (top), Explorer + CaseList (bottom, side by side)
// 
// NOTE: This module fetches from /api/quality_report/* (sampled cases table)
// NOT /api/coding_quality/* (full cases table)

import React, { useState, useCallback, useEffect, useMemo } from 'react';
import { useOutletContext, useSearchParams } from 'react-router-dom';

// Context
import { CaseFilterProvider } from '@/modules/coding-quality/context/CaseFilterContext';

// Layout
import GridContainer from '@/components/layout/GridContainer';

// Components
import SummaryTile from '../components/SummaryTile';
import ExplorerTile from '@/modules/coding-quality/components/ExplorerTile';
import CaseListTile from '@/modules/coding-quality/components/CaseListTile';

// Data fetching - from quality_report endpoint (sampled cases)
import { useQualityReportCases } from '../api/queries';
import { processCases } from '@/modules/coding-quality/utils/dataProcessor';

// Default tile configurations
const DEFAULT_TILES = [
  {
    id: 'qr_summary_01',
    type: 'summary',
    title: 'Summary',
  },
  {
    id: 'qr_explorer_01',
    type: 'explorer',
    title: 'Case Explorer',
  },
  {
    id: 'qr_case_list_01',
    type: 'case_list',
    title: 'Case List',
  },
];

// Default layouts - Summary on top (full width), Explorer + CaseList on bottom (side by side)
// Using 12 columns, 30px row height
const DEFAULT_LAYOUTS = {
  lg: [
    { i: 'qr_summary_01', x: 0, y: 0, w: 12, h: 10 },      // Full width, ~300px
    { i: 'qr_explorer_01', x: 0, y: 10, w: 6, h: 10 },    // Left half
    { i: 'qr_case_list_01', x: 6, y: 10, w: 6, h: 10 },   // Right half
  ],
  md: [
    { i: 'qr_summary_01', x: 0, y: 0, w: 10, h: 10 },
    { i: 'qr_explorer_01', x: 0, y: 10, w: 5, h: 10 },
    { i: 'qr_case_list_01', x: 5, y: 10, w: 5, h: 10 },
  ],
  sm: [
    { i: 'qr_summary_01', x: 0, y: 0, w: 6, h: 10 },
    { i: 'qr_explorer_01', x: 0, y: 10, w: 6, h: 10 },
    { i: 'qr_case_list_01', x: 0, y: 20, w: 6, h: 10 },
  ],
};

// Fixed connections: Summary → Explorer, Summary + Explorer → CaseList
const DEFAULT_CONNECTIONS = {
  'qr_explorer_01': ['qr_summary_01'],
  'qr_case_list_01': ['qr_summary_01', 'qr_explorer_01'],
};

// Storage keys
const LAYOUT_STORAGE_KEY = 'argus_layout_quality_report';
const TILES_STORAGE_KEY = 'argus_tiles_quality_report';

// Force reset layouts if version changes
const LAYOUT_VERSION = 'v4';

/**
 * Error boundary for the page
 */
class ErrorBoundary extends React.Component {
  state = { hasError: false, error: null };

  static getDerivedStateFromError(error) {
    return { hasError: true, error };
  }

  componentDidCatch(error, errorInfo) {
    console.error('Uncaught error in QualityReportPage:', error, errorInfo);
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
  // Get rule ID from URL
  const [searchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');

  // Fetch cases from quality_report endpoint (sampled cases table)
  const { data: rawCases, isLoading: casesLoading } = useQualityReportCases(ruleId);
  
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
  // Pass cases from quality_report endpoint to Explorer and CaseList
  const renderTile = useCallback((tile) => {
    const commonProps = {
      id: tile.id,
      title: tile.title,
      isEditMode,
    };

    switch (tile.type) {
      case 'summary':
        return <SummaryTile key={tile.id} {...commonProps} />;
      case 'explorer':
        // Pass cases from quality_report endpoint (bypasses coding_quality fetch)
        return <ExplorerTile key={tile.id} {...commonProps} cases={cases} casesLoading={casesLoading} />;
      case 'case_list':
        // Pass cases from quality_report endpoint (bypasses coding_quality fetch)
        return <CaseListTile key={tile.id} {...commonProps} cases={cases} casesLoading={casesLoading} />;
      default:
        return (
          <div key={tile.id} className="p-3 text-muted">
            Unknown tile type: {tile.type}
          </div>
        );
    }
  }, [isEditMode, cases, casesLoading]);

  return (
    <div className="h-100 overflow-auto" style={{ backgroundColor: 'var(--bg)' }}>
      <GridContainer
        layoutId="quality_report"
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
    </div>
  );
};

/**
 * Main Quality Report Page
 */
const QualityReportPage = () => {
  const { isEditMode } = useOutletContext();

  return (
    <ErrorBoundary>
      <CaseFilterProvider initialConnections={DEFAULT_CONNECTIONS}>
        <PageContent isEditMode={isEditMode} />
      </CaseFilterProvider>
    </ErrorBoundary>
  );
};

export default QualityReportPage;
