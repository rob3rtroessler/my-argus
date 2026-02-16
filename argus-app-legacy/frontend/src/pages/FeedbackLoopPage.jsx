/**
 * Feedback Loop Page
 * 
 * Main dashboard for the Feedback Loop module.
 * Compares CMX model predictions against hospital-submitted codesets.
 * 
 * Flow: Ingestion & Summary → Codeset Explorer → Codeset Detail
 */
import React, { useState, useCallback, useEffect } from 'react';
import { useOutletContext } from 'react-router-dom';
import { FblFilterProvider, useFblFilters } from '../modules/feedback-loop/context/FblFilterContext';
import FblIngestionHistoryTile from '../modules/feedback-loop/components/FblIngestionHistoryTile';
import FblCodesetExplorerTile from '../modules/feedback-loop/components/FblCodesetExplorerTile';
import FblCodesetDetailTile from '../modules/feedback-loop/components/FblCodesetDetailTile';
import GridContainer from '../components/layout/GridContainer';

// Default layouts for different breakpoints
// Row 1: Ingestion & Summary (full width)
// Row 2: Codeset Explorer (w:6) + Codeset Detail (w:6)
const DEFAULT_LAYOUTS = {
  lg: [
    { i: 'fbl-ingestion-history', x: 0, y: 0, w: 12, h: 10, minW: 8, minH: 6 },
    { i: 'fbl-codeset-explorer', x: 0, y: 10, w: 6, h: 10, minW: 4, minH: 5 },
    { i: 'fbl-codeset-detail', x: 6, y: 10, w: 6, h: 10, minW: 4, minH: 5 },
  ],
  md: [
    { i: 'fbl-ingestion-history', x: 0, y: 0, w: 10, h: 10, minW: 6, minH: 5 },
    { i: 'fbl-codeset-explorer', x: 0, y: 10, w: 5, h: 10, minW: 3, minH: 5 },
    { i: 'fbl-codeset-detail', x: 5, y: 10, w: 5, h: 10, minW: 3, minH: 5 },
  ],
  sm: [
    { i: 'fbl-ingestion-history', x: 0, y: 0, w: 6, h: 12, minW: 6, minH: 5 },
    { i: 'fbl-codeset-explorer', x: 0, y: 12, w: 6, h: 10, minW: 3, minH: 5 },
    { i: 'fbl-codeset-detail', x: 0, y: 22, w: 6, h: 10, minW: 3, minH: 5 },
  ],
};

function PageContent() {
  // Get edit mode from DashboardLayout context
  const { isEditMode } = useOutletContext();
  const [layouts, setLayouts] = useState(DEFAULT_LAYOUTS);
  const { addConnection, connections } = useFblFilters();
  
  // Set up default connections:
  // - Codeset Explorer subscribes to Ingestion & Summary
  // - Codeset Detail subscribes to Codeset Explorer
  useEffect(() => {
    // Codeset Explorer → Ingestion & Summary
    const explorerPubs = connections['fbl-codeset-explorer'] || [];
    if (!explorerPubs.includes('fbl-ingestion-history')) {
      addConnection('fbl-codeset-explorer', 'fbl-ingestion-history');
    }
    
    // Codeset Detail → Codeset Explorer
    const detailPubs = connections['fbl-codeset-detail'] || [];
    if (!detailPubs.includes('fbl-codeset-explorer')) {
      addConnection('fbl-codeset-detail', 'fbl-codeset-explorer');
    }
  }, []); // eslint-disable-line react-hooks/exhaustive-deps
  
  // Handle layout changes
  const handleLayoutChange = useCallback((currentLayout, allLayouts) => {
    setLayouts(allLayouts);
  }, []);

  // DEBUG: Press Ctrl+Shift+L to log current layout to console
  useEffect(() => {
    const handleKeyDown = (e) => {
      if (e.ctrlKey && e.shiftKey && e.key === 'L') {
        console.log('=== CURRENT FBL LAYOUT ===');
        console.log('Copy this and paste it back:');
        console.log(JSON.stringify(layouts, null, 2));
        console.log('=== END LAYOUT ===');
        
        // Also copy to clipboard
        navigator.clipboard.writeText(JSON.stringify(layouts, null, 2))
          .then(() => console.log('✓ Layout copied to clipboard!'))
          .catch(() => console.log('Could not copy to clipboard'));
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [layouts]);
  
  return (
    <div className="feedback-loop-page h-100 overflow-auto" style={{ background: 'white' }}>
      <GridContainer
        layoutId="fbl_workspace"
        layouts={layouts}
        isEditMode={isEditMode}
        onLayoutChange={handleLayoutChange}
      >
        <div key="fbl-ingestion-history">
          <FblIngestionHistoryTile
            id="fbl-ingestion-history"
            isEditMode={isEditMode}
          />
        </div>
        <div key="fbl-codeset-explorer">
          <FblCodesetExplorerTile
            id="fbl-codeset-explorer"
            isEditMode={isEditMode}
          />
        </div>
        <div key="fbl-codeset-detail">
          <FblCodesetDetailTile
            id="fbl-codeset-detail"
            isEditMode={isEditMode}
          />
        </div>
      </GridContainer>
    </div>
  );
}

export default function FeedbackLoopPage() {
  return (
    <FblFilterProvider>
      <PageContent />
    </FblFilterProvider>
  );
}

