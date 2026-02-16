// E/M Analytics Page
// Provider/coder billing pattern analysis with benchmark comparison

import React, { useState, useCallback, useEffect, useMemo } from 'react';
import { useOutletContext } from 'react-router-dom';

import { EMProvider } from '@/modules/em-analytics/context/EMContext';
import EMExplorerTile from '@/modules/em-analytics/components/EMExplorerTile';
import EMProviderListTile from '@/modules/em-analytics/components/EMProviderListTile';
import EMSpecialtyListTile from '@/modules/em-analytics/components/EMSpecialtyListTile';
import EMSummaryTile from '@/modules/em-analytics/components/EMSummaryTile';
import EMDataSourceModal from '@/modules/em-analytics/components/EMDataSourceModal';
import EMProviderDetailModal from '@/modules/em-analytics/components/EMProviderDetailModal';
import EMSpecialtyDetailModal from '@/modules/em-analytics/components/EMSpecialtyDetailModal';
import { buildBenchmarkLookup } from '@/modules/em-analytics/utils/emDataProcessor';
import GridContainer from '@/components/layout/GridContainer';
import { useEMContext } from '@/modules/em-analytics/context/EMContext';
import { useEMPatternsRaw, useEMBenchmark } from '@/modules/em-analytics/api/queries';
import { useDemo, useDemoBuilder } from '@/modules/mechanics/demo';

// Default tile configurations
const DEFAULT_TILES = [
  {
    id: 'em_summary',
    type: 'summary',
    title: 'E/M Summary',
  },
  {
    id: 'em_specialty_list',
    type: 'specialty_list',
    title: 'Specialty Breakdown',
  },
  {
    id: 'em_provider_list',
    type: 'provider_list',
    title: 'Provider Breakdown',
  },
  {
    id: 'em_explorer',
    type: 'explorer',
    title: 'E/M Explorer',
  },
];

// Default layouts
// Top row: Summary (left) + Specialty List (center-left) + Explorer (right, full height)
// Bottom row: Provider List (spans under Summary + Specialty)
// Using 12 columns, ~30px row height
const DEFAULT_LAYOUTS = {
  lg: [
    { i: 'em_summary', x: 0, y: 0, w: 4, h: 9 },           // Top-left
    { i: 'em_specialty_list', x: 4, y: 0, w: 3, h: 9 },    // Top-center (next to summary)
    { i: 'em_provider_list', x: 0, y: 9, w: 7, h: 8 },     // Bottom-left (under summary + specialty)
    { i: 'em_explorer', x: 7, y: 0, w: 5, h: 17 },         // Right (full height)
  ],
  md: [
    { i: 'em_summary', x: 0, y: 0, w: 5, h: 10 },
    { i: 'em_specialty_list', x: 5, y: 0, w: 5, h: 10 },
    { i: 'em_provider_list', x: 0, y: 10, w: 5, h: 12 },
    { i: 'em_explorer', x: 5, y: 10, w: 5, h: 12 },
  ],
  sm: [
    { i: 'em_summary', x: 0, y: 0, w: 6, h: 10 },
    { i: 'em_specialty_list', x: 0, y: 10, w: 6, h: 10 },
    { i: 'em_explorer', x: 0, y: 20, w: 6, h: 14 },
    { i: 'em_provider_list', x: 0, y: 34, w: 6, h: 12 },
  ],
};

// Storage keys (must match layoutId passed to GridContainer)
const LAYOUT_STORAGE_KEY = 'argus_layout_em_analytics';
const TILES_STORAGE_KEY = 'argus_tiles_em_analytics';

// Force reset layouts if version changes (bumped to v3 for specialty list tile)
const LAYOUT_VERSION = 'v3';

/**
 * Error boundary for the page
 */
class ErrorBoundary extends React.Component {
  state = { hasError: false, error: null };

  static getDerivedStateFromError(error) {
    return { hasError: true, error };
  }

  componentDidCatch(error, errorInfo) {
    console.error('Uncaught error in EMAnalyticsPage:', error, errorInfo);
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
const PageContent = () => {
  // Get edit mode from DashboardLayout context
  const { isEditMode } = useOutletContext();
  
  // Modal state for data source selector
  const [showSourceModal, setShowSourceModal] = useState(false);
  
  // Get context values
  const { dataSource, setDataSource, detailModalProvider, setDetailModalProvider, detailModalSpecialty, setDetailModalSpecialty, updateConnections } = useEMContext();

  // Default tile connections: Provider List <- Explorer <- Summary (apply once on mount)
  const defaultConnectionsApplied = React.useRef(false);
  useEffect(() => {
    if (defaultConnectionsApplied.current || !updateConnections) return;
    defaultConnectionsApplied.current = true;
    updateConnections('em_provider_list', ['em_explorer']);
    updateConnections('em_explorer', ['em_summary']);
  }, [updateConnections]);
  
  // Data for provider/specialty detail modals
  const { data: rawData } = useEMPatternsRaw(dataSource);
  const { data: benchmarkData } = useEMBenchmark();
  
  // Build benchmark lookup for specialty detail modal
  const benchmarkLookup = React.useMemo(() => {
    return buildBenchmarkLookup(benchmarkData);
  }, [benchmarkData]);
  
  // Load saved layouts from localStorage (with version check)
  const [layouts, setLayouts] = useState(() => {
    try {
      const savedVersion = localStorage.getItem(`${LAYOUT_STORAGE_KEY}_version`);
      // Reset to defaults if version changed
      if (savedVersion !== LAYOUT_VERSION) {
        localStorage.setItem(`${LAYOUT_STORAGE_KEY}_version`, LAYOUT_VERSION);
        localStorage.removeItem(LAYOUT_STORAGE_KEY);
        localStorage.removeItem(TILES_STORAGE_KEY);
        return DEFAULT_LAYOUTS;
      }
      const saved = localStorage.getItem(LAYOUT_STORAGE_KEY);
      return saved ? JSON.parse(saved) : DEFAULT_LAYOUTS;
    } catch {
      return DEFAULT_LAYOUTS;
    }
  });

  // Load saved tiles from localStorage
  const [tiles, setTiles] = useState(() => {
    try {
      const savedVersion = localStorage.getItem(`${LAYOUT_STORAGE_KEY}_version`);
      if (savedVersion !== LAYOUT_VERSION) {
        return DEFAULT_TILES;
      }
      const saved = localStorage.getItem(TILES_STORAGE_KEY);
      return saved ? JSON.parse(saved) : DEFAULT_TILES;
    } catch {
      return DEFAULT_TILES;
    }
  });

  // Demo integration - get demo state
  const { isPlaying, currentSlide } = useDemo();
  
  // Builder integration - get builder state
  const { 
    isBuilding, 
    currentSlide: builderSlide, 
    saveLayouts: saveBuilderLayouts 
  } = useDemoBuilder();

  // Map demo tile types to internal types
  const DEMO_TYPE_MAP = {
    'EM_SUMMARY': 'summary',
    'EM_SPECIALTY_LIST': 'specialty_list',
    'EM_PROVIDER_LIST': 'provider_list',
    'EM_EXPLORER': 'explorer',
  };

  // Override tiles and layouts when in demo or builder mode
  const activeTiles = useMemo(() => {
    // Builder mode: filter to only show tiles in current slide
    if (isBuilding && builderSlide) {
      const slideTileIds = new Set(builderSlide.tiles.map(t => t.id));
      return tiles.filter(tile => slideTileIds.has(tile.id));
    }
    
    // Demo playback mode: show demo tiles
    if (isPlaying && currentSlide) {
      return currentSlide.tiles.map(demoTile => ({
        id: demoTile.id,
        type: DEMO_TYPE_MAP[demoTile.type] || 'summary',
        title: demoTile.title || demoTile.type,
      }));
    }
    
    // Normal mode: show all tiles
    return tiles;
  }, [isBuilding, builderSlide, isPlaying, currentSlide, tiles]);

  const activeLayouts = useMemo(() => {
    // Builder mode: use layouts from builder slide (if available)
    if (isBuilding && builderSlide) {
      const builderLayout = builderSlide.tiles
        .filter(t => t.layout) // Only tiles with layout data
        .map(t => ({
          i: t.id,
          x: t.layout.x,
          y: t.layout.y,
          w: t.layout.w,
          h: t.layout.h,
        }));
      
      // If slide has layout data, use it; otherwise fall back to saved layouts
      if (builderLayout.length > 0) {
        return {
          lg: builderLayout,
          md: builderLayout,
          sm: builderLayout,
        };
      }
      
      // No layout data yet, use current saved layouts but filter to visible tiles
      const slideTileIds = new Set(builderSlide.tiles.map(t => t.id));
      return {
        lg: layouts.lg?.filter(l => slideTileIds.has(l.i)) || [],
        md: layouts.md?.filter(l => slideTileIds.has(l.i)) || [],
        sm: layouts.sm?.filter(l => slideTileIds.has(l.i)) || [],
      };
    }
    
    // Demo playback mode: use demo layouts
    if (isPlaying && currentSlide) {
      const demoLayout = currentSlide.tiles.map(demoTile => ({
        i: demoTile.id,
        x: demoTile.position.x,
        y: demoTile.position.y,
        w: demoTile.position.w,
        h: demoTile.position.h,
      }));

      return {
        lg: demoLayout,
        md: demoLayout,
        sm: demoLayout,
      };
    }
    
    // Normal mode: use saved layouts
    return layouts;
  }, [isBuilding, builderSlide, isPlaying, currentSlide, layouts]);

  // Save layouts to localStorage (but NOT during demo playback or builder mode)
  useEffect(() => {
    if (!isPlaying && !isBuilding) {
      localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(layouts));
    }
  }, [layouts, isPlaying, isBuilding]);

  // Save tiles to localStorage (but NOT during demo playback or builder mode)
  useEffect(() => {
    if (!isPlaying && !isBuilding) {
      localStorage.setItem(TILES_STORAGE_KEY, JSON.stringify(tiles));
    }
  }, [tiles, isPlaying, isBuilding]);

  // Handle layout changes
  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    // In builder mode, save to builder context
    if (isBuilding && saveBuilderLayouts) {
      saveBuilderLayouts(allLayouts);
    } else if (!isPlaying) {
      // Normal mode ONLY (not demo playback), save to local state
      setLayouts(allLayouts);
    }
    // If isPlaying is true, do nothing - don't save demo layouts
  }, [isBuilding, isPlaying, saveBuilderLayouts]);

  // Render tile by type
  const renderTile = useCallback((tile) => {
    const commonProps = {
      id: tile.id,
      title: tile.title,
      isEditMode,
    };

    switch (tile.type) {
      case 'explorer':
        return <EMExplorerTile key={tile.id} {...commonProps} />;
      case 'provider_list':
        return <EMProviderListTile key={tile.id} {...commonProps} />;
      case 'specialty_list':
        return <EMSpecialtyListTile key={tile.id} {...commonProps} />;
      case 'summary':
        return (
          <EMSummaryTile 
            key={tile.id} 
            {...commonProps}
            onOpenSourceModal={() => setShowSourceModal(true)}
          />
        );
      default:
        return (
          <div key={tile.id} className="p-3 text-muted">
            Unknown tile type: {tile.type}
          </div>
        );
    }
  }, [isEditMode]);

  return (
    <div className="h-100 overflow-auto" style={{ backgroundColor: 'var(--bg)' }}>
      <GridContainer
        key={isPlaying ? 'demo-mode' : isBuilding ? 'builder-mode' : 'normal-mode'}
        layoutId="em_analytics"
        layouts={activeLayouts}
        onLayoutChange={handleLayoutChange}
        isEditMode={isEditMode && !isPlaying}
      >
        {activeTiles.map((tile) => (
          <div key={tile.id} className="tile-wrapper">
            {renderTile(tile)}
          </div>
        ))}
      </GridContainer>
      
      {/* Data Source Selection Modal */}
      <EMDataSourceModal
        show={showSourceModal}
        onHide={() => setShowSourceModal(false)}
        onSelect={setDataSource}
        currentSource={dataSource}
      />
      
      {/* Provider Detail Modal */}
      <EMProviderDetailModal
        show={!!detailModalProvider}
        onHide={() => setDetailModalProvider(null)}
        provider={detailModalProvider}
        rawData={rawData}
        benchmarkData={benchmarkData}
      />
      
      {/* Specialty Detail Modal */}
      <EMSpecialtyDetailModal
        show={!!detailModalSpecialty}
        onHide={() => setDetailModalSpecialty(null)}
        specialty={detailModalSpecialty}
        benchmarkLookup={benchmarkLookup}
      />
    </div>
  );
};

/**
 * Main E/M Analytics Page
 */
const EMAnalyticsPage = () => {
  return (
    <ErrorBoundary>
      <EMProvider>
        <PageContent />
      </EMProvider>
    </ErrorBoundary>
  );
};

export default EMAnalyticsPage;
