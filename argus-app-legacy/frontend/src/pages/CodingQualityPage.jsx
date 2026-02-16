import React, { useEffect, useState, useCallback, useMemo } from 'react';
import { useOutletContext, useSearchParams } from 'react-router-dom';
import { Alert } from 'react-bootstrap';
import GridContainer from '@/components/layout/GridContainer';
import SummaryTile from '@/modules/coding-quality/components/SummaryTile';
import ExplorerTile from '@/modules/coding-quality/components/ExplorerTile';
import CaseListTile from '@/modules/coding-quality/components/CaseListTile';
import SlicerTile from '@/modules/coding-quality/components/SlicerTile';
import KaleidoscopeTile from '@/modules/coding-quality/components/KaleidoscopeTile';
import AddTileModal from '@/components/modals/AddTileModal';
import { CaseFilterProvider, useCaseFilters } from '@/modules/coding-quality/context/CaseFilterContext';
import { applyConfiguration, captureConfiguration } from '@/modules/coding-quality/components/kaleidoscope/configurationUtils';

// Initial Layout - ICD Deep Dive View
const initialLayouts = {
  lg: [
    { i: 'summary_01', x: 0, y: 0, w: 4, h: 10 },
    { i: 'explorer_01', x: 4, y: 0, w: 3, h: 10 },
    { i: 'slicer_cpt_overview', x: 7, y: 0, w: 3, h: 10 },
    { i: 'kaleidoscope_01', x: 10, y: 0, w: 2, h: 10 },
    { i: 'slicer_icd', x: 0, y: 10, w: 4, h: 9 },
    { i: 'slicer_icd_drill', x: 4, y: 10, w: 4, h: 9 },
    { i: 'case_list_01', x: 8, y: 10, w: 4, h: 9 },
  ],
  md: [
    { i: 'summary_01', x: 0, y: 0, w: 10, h: 10 },
    { i: 'explorer_01', x: 0, y: 10, w: 7, h: 12 },
    { i: 'kaleidoscope_01', x: 7, y: 10, w: 3, h: 12 },
    { i: 'slicer_cpt_overview', x: 0, y: 22, w: 5, h: 10 },
    { i: 'slicer_icd', x: 0, y: 32, w: 4, h: 10 },
    { i: 'slicer_icd_drill', x: 4, y: 32, w: 3, h: 10 },
    { i: 'case_list_01', x: 0, y: 42, w: 10, h: 10 },
  ],
};

// Default tiles configuration - ICD Deep Dive View
const DEFAULT_TILES = [
    { id: 'summary_01', type: 'summary', title: 'Summary', config: { scoreField: 'total_new_score' } },
    { id: 'explorer_01', type: 'explorer', title: 'Explorer', config: { xField: 'overall_final_category', yField: 'total_new_score', colorField: 'overall_final_category', sizeField: 'count', aggregation: { enabled: true } } },
    { id: 'slicer_cpt_overview', type: 'slicer', title: 'CPT Slicer', config: { labelType: 'cpt', yAxis: 'code', stackBy: 'assessment', sortBy: 'total_desc', minOccurrences: 1 } },
    { id: 'kaleidoscope_01', type: 'kaleidoscope', title: 'Kaleidoscope' },
    { id: 'slicer_icd', type: 'slicer', title: 'ICD Slicer', config: { labelType: 'icd', yAxis: 'code', stackBy: 'assessment', sortBy: 'total_desc', minOccurrences: 1 } },
    { id: 'slicer_icd_drill', type: 'slicer', title: 'ICD Drill Through', config: { labelType: 'icd', yAxis: 'code', stackBy: 'assessment', sortBy: 'total_desc', minOccurrences: 1 } },
    { id: 'case_list_01', type: 'case_list', title: 'Case List' },
];

// Initial Connection Graph - ICD Deep Dive flow
const DEFAULT_CONNECTIONS = {
  'explorer_01': ['summary_01'],
  'slicer_cpt_overview': ['explorer_01'],
  'slicer_icd': ['slicer_cpt_overview'],
  'slicer_icd_drill': ['slicer_icd'],
  'case_list_01': ['slicer_icd_drill']
};

// Storage keys
const LAYOUT_STORAGE_KEY = 'argus_layout_coding_quality_workspace';
const TILES_STORAGE_KEY = 'argus_tiles_coding_quality_workspace';

// Simple Error Boundary Component
class ErrorBoundary extends React.Component {
  constructor(props) {
    super(props);
    this.state = { hasError: false, error: null };
  }

  static getDerivedStateFromError(error) {
    return { hasError: true, error };
  }

  componentDidCatch(error, errorInfo) {
    console.error("Uncaught error in CodingQualityPage:", error, errorInfo);
  }

  render() {
    if (this.state.hasError) {
      return (
        <div className="p-4 m-4 bg-white border rounded shadow-sm text-center">
          <h4 className="text-danger mb-3">Something went wrong in the dashboard.</h4>
          <p className="text-muted mb-4">
            The application encountered an unexpected error. Please try refreshing the page.
          </p>
          <Alert variant="danger" className="text-start overflow-auto" style={{ maxHeight: '200px' }}>
            <small style={{ whiteSpace: 'pre-wrap' }}>
              {this.state.error?.toString()}
            </small>
          </Alert>
          <button 
            className="btn btn-primary"
            onClick={() => window.location.reload()}
          >
            Reload Page
          </button>
        </div>
      );
    }

    return this.props.children; 
  }
}

const PageContent = ({ isEditMode, showAddTileModal, setShowAddTileModal }) => {
  const { updateConnections, clearAllFilters, connections } = useCaseFilters();
  const [searchParams, setSearchParams] = useSearchParams();
  const ruleId = searchParams.get('rule_id');
  
  // Load layouts from localStorage or use defaults
  const [layouts, setLayouts] = useState(() => {
    const saved = localStorage.getItem(LAYOUT_STORAGE_KEY);
    if (saved) {
      try {
        return JSON.parse(saved);
      } catch (e) {
        console.warn('Failed to parse saved layouts, using defaults');
      }
    }
    return initialLayouts;
  });
  
  // Load tiles from localStorage or use defaults (with migration for new tile types)
  const [tiles, setTiles] = useState(() => {
    const saved = localStorage.getItem(TILES_STORAGE_KEY);
    if (saved) {
      try {
        let parsed = JSON.parse(saved);
        
        // Migration: Add Kaleidoscope tile if missing
        const hasKaleidoscope = parsed.some(t => t.type === 'kaleidoscope');
        if (!hasKaleidoscope) {
          parsed = [
            ...parsed.slice(0, 2), // summary, explorer
            { id: 'kaleidoscope_01', type: 'kaleidoscope', title: 'Kaleidoscope' },
            ...parsed.slice(2) // rest
          ];
        }

        // Migration: Add ICD Drill Through slicer if missing
        const hasIcdDrill = parsed.some(t => t.id === 'slicer_icd_drill');
        if (!hasIcdDrill) {
          const icdSlicerIdx = parsed.findIndex(t => t.id === 'slicer_icd');
          if (icdSlicerIdx !== -1) {
            parsed.splice(icdSlicerIdx + 1, 0, {
              id: 'slicer_icd_drill',
              type: 'slicer',
              title: 'ICD Drill Through',
              config: { labelType: 'icd', yAxis: 'code', stackBy: 'assessment', sortBy: 'total_desc', minOccurrences: 1 }
            });
          }
        }

        // Migration: Standardize tile titles
        const titleMigrations = {
          'slicer_cpt_overview': 'CPT Slicer',
          'slicer_icd': 'ICD Slicer',
          'case_list_01': 'Case List'
        };
        parsed = parsed.map(t => {
          if (titleMigrations[t.id] && t.title !== titleMigrations[t.id]) {
            return { ...t, title: titleMigrations[t.id] };
          }
          return t;
        });
        
        return parsed;
      } catch (e) {
        console.warn('Failed to parse saved tiles, using defaults');
      }
    }
    return DEFAULT_TILES;
  });

  // Load layouts with migration for new tiles
  useEffect(() => {
    let needsUpdate = false;
    const updated = { ...layouts };

    // Migration: Add Kaleidoscope layout if missing
    const hasKaleidoscopeTile = tiles.some(t => t.id === 'kaleidoscope_01');
    const hasKaleidoscopeLayout = layouts.lg?.some(l => l.i === 'kaleidoscope_01');
    if (hasKaleidoscopeTile && !hasKaleidoscopeLayout) {
      if (updated.lg && !updated.lg.some(l => l.i === 'kaleidoscope_01')) {
        updated.lg = [...updated.lg, { i: 'kaleidoscope_01', x: 10, y: 0, w: 2, h: 10 }];
        needsUpdate = true;
      }
      if (updated.md && !updated.md.some(l => l.i === 'kaleidoscope_01')) {
        updated.md = [...updated.md, { i: 'kaleidoscope_01', x: 7, y: 12, w: 3, h: 12 }];
        needsUpdate = true;
      }
    }

    // Migration: Add ICD Drill Through layout if missing
    const hasIcdDrillTile = tiles.some(t => t.id === 'slicer_icd_drill');
    const hasIcdDrillLayout = layouts.lg?.some(l => l.i === 'slicer_icd_drill');
    if (hasIcdDrillTile && !hasIcdDrillLayout) {
      if (updated.lg && !updated.lg.some(l => l.i === 'slicer_icd_drill')) {
        updated.lg = [...updated.lg, { i: 'slicer_icd_drill', x: 4, y: 10, w: 4, h: 9 }];
        needsUpdate = true;
      }
      if (updated.md && !updated.md.some(l => l.i === 'slicer_icd_drill')) {
        updated.md = [...updated.md, { i: 'slicer_icd_drill', x: 4, y: 32, w: 3, h: 10 }];
        needsUpdate = true;
      }
    }

    if (needsUpdate) {
      setLayouts(updated);
    }
  }, [tiles, layouts]);

  // Persist tiles to localStorage when they change
  useEffect(() => {
    localStorage.setItem(TILES_STORAGE_KEY, JSON.stringify(tiles));
  }, [tiles]);

  // Persist layouts to localStorage when they change
  useEffect(() => {
    localStorage.setItem(LAYOUT_STORAGE_KEY, JSON.stringify(layouts));
  }, [layouts]);

  // Initialize default connections on mount
  useEffect(() => {
      Object.entries(DEFAULT_CONNECTIONS).forEach(([subscriber, publishers]) => {
          updateConnections(subscriber, publishers);
      });
  }, [updateConnections]);

  // Handle layout changes from GridContainer
  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
      setLayouts(allLayouts);
  }, []);

  // Handle adding a new tile
  const handleAddTile = useCallback((tileType) => {
      const id = `${tileType}_${Date.now().toString(36)}`;
      const newItem = { i: id, x: 0, y: Infinity, w: 6, h: 12, minW: 3, minH: 6 };
      
      setLayouts(prev => {
          const updated = { ...prev };
          Object.keys(updated).forEach(bp => {
              const bpItem = { ...newItem };
              if (bp === 'md') { bpItem.w = 5; bpItem.h = 10; }
              if (bp === 'sm') { bpItem.w = 6; bpItem.h = 10; }
              if (bp === 'xs') { bpItem.w = 4; bpItem.h = 8; }
              if (bp === 'xxs') { bpItem.w = 2; bpItem.h = 8; }
              updated[bp] = [...(updated[bp] || []), bpItem];
          });
          return updated;
      });
      
      const titleMap = {
          slicer: 'New Slicer',
          explorer: 'New Explorer',
          summary: 'New Summary',
          case_list: 'New Case List',
          kaleidoscope: 'Kaleidoscope'
      };
      
      setTiles(prev => [...prev, { 
          id, 
          type: tileType, 
          title: titleMap[tileType] || 'New Tile' 
      }]);
      
      // Default connection: Connect to Explorer
      updateConnections(id, ['explorer_01']);
  }, [updateConnections]);

  // Handle removing a tile
  const handleRemoveTile = useCallback((tileId) => {
      // Remove from layouts (all breakpoints)
      setLayouts(prev => {
          const updated = { ...prev };
          Object.keys(updated).forEach(bp => {
              updated[bp] = (updated[bp] || []).filter(item => item.i !== tileId);
          });
          return updated;
      });
      
      // Remove from tiles
      setTiles(prev => prev.filter(tile => tile.id !== tileId));
  }, []);

  // Handle tile title change
  const handleTitleChange = useCallback((tileId, newTitle) => {
      setTiles(prev => 
          prev.map(tile => 
              tile.id === tileId ? { ...tile, title: newTitle } : tile
          )
      );
  }, []);

  // Handle applying a Kaleidoscope configuration (full schema)
  const handleApplyConfig = useCallback((config) => {
      applyConfiguration(config, {
          setRuleId: (newRuleId) => {
              if (newRuleId && newRuleId !== ruleId) {
                  setSearchParams({ rule_id: newRuleId });
              }
          },
          setTiles,
          setLayouts,
          updateConnections,
          clearAllFilters,
          applyTileState: (tileId, state) => {
              // Update tile config with settings
              if (state.settings) {
                  setTiles(prev => prev.map(tile => 
                      tile.id === tileId 
                          ? { ...tile, config: { ...tile.config, ...state.settings } }
                          : tile
                  ));
              }
              // Note: filters and selections are handled per-tile internally
              // They would need to be passed via props and managed by each tile
          }
      });
  }, [ruleId, setSearchParams, updateConnections, clearAllFilters]);

  // Handle config changes from tiles (so we have the latest config when saving)
  const handleTileConfigChange = useCallback((tileId, newConfig) => {
      setTiles(prev => prev.map(t => 
          t.id === tileId ? { ...t, config: newConfig } : t
      ));
  }, []);

  // Handle selection changes from tiles (so we have the latest selection when saving)
  const handleTileSelectionChange = useCallback((tileId, newSelection) => {
      setTiles(prev => prev.map(t => 
          t.id === tileId ? { ...t, selection: newSelection } : t
      ));
  }, []);

  // Capture current state for saving (passed to Kaleidoscope)
  const handleCaptureConfig = useCallback(() => {
      return captureConfiguration({
          ruleId,
          tiles,
          layouts,
          connections,
          tileStates: {} // TODO: Collect from each tile via refs
      });
  }, [ruleId, tiles, layouts, connections]);

  // Render tile component based on type
  const renderTile = (tile) => {
      const commonProps = {
          id: tile.id,
          title: tile.title,
          isEditMode: isEditMode,
          onRemove: () => handleRemoveTile(tile.id),
          onTitleChange: (newTitle) => handleTitleChange(tile.id, newTitle),
          onConfigChange: handleTileConfigChange,
          onSelectionChange: handleTileSelectionChange
      };

      switch (tile.type) {
          case 'summary':
              return <SummaryTile key={tile.id} {...commonProps} />;
          case 'explorer':
              return <ExplorerTile key={tile.id} {...commonProps} config={tile.config} />;
          case 'kaleidoscope':
              return <KaleidoscopeTile 
                  key={tile.id} 
                  {...commonProps} 
                  onApplyConfig={handleApplyConfig}
                  onCaptureConfig={handleCaptureConfig}
                  currentTiles={tiles}
                  currentLayouts={layouts}
                  currentConnections={connections}
              />;
          case 'slicer':
              return <SlicerTile 
                  key={tile.id} 
                  {...commonProps} 
                  initialConfig={tile.config}
                  initialSelection={tile.selection}
                  configVersion={tile._configVersion}
              />;
          case 'case_list':
              return <CaseListTile key={tile.id} {...commonProps} />;
          default:
              return null;
      }
  };

  return (
    <div className="d-flex flex-column h-100 position-relative">
        <GridContainer 
            layoutId="coding_quality_workspace"
            layouts={layouts}
            isEditMode={isEditMode}
            onLayoutChange={handleLayoutChange}
        >
            {tiles.map(tile => renderTile(tile))}
        </GridContainer>

        {/* Add Tile Modal */}
        <AddTileModal 
            show={showAddTileModal}
            onHide={() => setShowAddTileModal(false)}
            onAddTile={handleAddTile}
        />
    </div>
  );
};

const CodingQualityPage = () => {
  const { isEditMode, showAddTileModal, setShowAddTileModal } = useOutletContext();

  return (
    <ErrorBoundary>
      <CaseFilterProvider>
          <PageContent 
              isEditMode={isEditMode} 
              showAddTileModal={showAddTileModal}
              setShowAddTileModal={setShowAddTileModal}
          />
      </CaseFilterProvider>
    </ErrorBoundary>
  );
};

export default CodingQualityPage;
