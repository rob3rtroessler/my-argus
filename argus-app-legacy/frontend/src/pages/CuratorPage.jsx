/**
 * Curator Page
 * 
 * Main dashboard for the Curator module.
 * Enables users to select samples of cases to send to Coding Quality Assessment (CQA).
 * 
 * Layout:
 *   - Left: CuratorRouterTile (mode selection, current selection display)
 *   - Center: CuratorSunburstTile (hierarchical exploration + integrated case list)
 *   - Right: CuratorBasketTile (final collection before CQA)
 */
import React, { useState, useCallback, useEffect } from 'react';
import { useOutletContext } from 'react-router-dom';
import { CuratorProvider } from '../modules/curator/context/CuratorContext';
import CuratorRouterTile from '../modules/curator/components/CuratorRouterTile';
import CuratorSunburstTile from '../modules/curator/components/CuratorSunburstTile';
import CuratorBasketTile from '../modules/curator/components/CuratorBasketTile';
import GridContainer from '../components/layout/GridContainer';

// Layout: Router (left), Sunburst with integrated case list (center), Basket (right)
const DEFAULT_LAYOUTS = {
  lg: [
    { i: 'curator-router', x: 0, y: 0, w: 3, h: 17, minW: 2, minH: 10 },
    { i: 'curator-sunburst', x: 3, y: 0, w: 6, h: 17, minW: 4, minH: 10 },
    { i: 'curator-basket', x: 9, y: 0, w: 3, h: 17, minW: 2, minH: 10 },
  ],
  md: [
    { i: 'curator-router', x: 0, y: 0, w: 3, h: 18, minW: 2, minH: 8 },
    { i: 'curator-sunburst', x: 3, y: 0, w: 5, h: 18, minW: 3, minH: 8 },
    { i: 'curator-basket', x: 8, y: 0, w: 2, h: 18, minW: 2, minH: 8 },
  ],
  sm: [
    { i: 'curator-router', x: 0, y: 0, w: 6, h: 8, minW: 3, minH: 5 },
    { i: 'curator-sunburst', x: 0, y: 8, w: 6, h: 14, minW: 4, minH: 8 },
    { i: 'curator-basket', x: 0, y: 22, w: 6, h: 8, minW: 3, minH: 5 },
  ],
};

function PageContent() {
  // Get edit mode from DashboardLayout context
  const { isEditMode } = useOutletContext();
  const [layouts, setLayouts] = useState(DEFAULT_LAYOUTS);
  
  // Handle layout changes
  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    setLayouts(allLayouts);
  }, []);

  // DEBUG: Press Ctrl+Shift+L to log current layout to console
  useEffect(() => {
    const handleKeyDown = (e) => {
      if (e.ctrlKey && e.shiftKey && e.key === 'L') {
        console.log('=== CURRENT CURATOR LAYOUT ===');
        console.log(JSON.stringify(layouts, null, 2));
        navigator.clipboard.writeText(JSON.stringify(layouts, null, 2))
          .then(() => console.log('✓ Layout copied to clipboard!'))
          .catch(() => console.log('Could not copy to clipboard'));
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [layouts]);
  
  return (
    <div className="curator-page h-100 overflow-auto" style={{ background: 'white' }}>
      <GridContainer
        layoutId="curator_workspace"
        layouts={layouts}
        isEditMode={isEditMode}
        onLayoutChange={handleLayoutChange}
      >
        <div key="curator-router">
          <CuratorRouterTile
            id="curator-router"
            isEditMode={isEditMode}
          />
        </div>
        <div key="curator-sunburst">
          <CuratorSunburstTile
            id="curator-sunburst"
            isEditMode={isEditMode}
          />
        </div>
        <div key="curator-basket">
          <CuratorBasketTile
            id="curator-basket"
            isEditMode={isEditMode}
          />
        </div>
      </GridContainer>
    </div>
  );
}

export default function CuratorPage() {
  return (
    <CuratorProvider>
      <PageContent />
    </CuratorProvider>
  );
}

