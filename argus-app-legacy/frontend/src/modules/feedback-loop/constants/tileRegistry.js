/**
 * FBL Tile Registry & Capabilities
 * 
 * Defines the constraints for the Dynamic Wiring system in Feedback Loop module.
 */

export const FBL_TILE_TYPES = {
  INGESTION_HISTORY: 'FBL_INGESTION_HISTORY',
  MODULE_SCORECARD: 'FBL_MODULE_SCORECARD',
  CODESET_EXPLORER: 'FBL_CODESET_EXPLORER',
  CODESET_DETAIL: 'FBL_CODESET_DETAIL',
};

export const FBL_TILE_CAPABILITIES = {
  [FBL_TILE_TYPES.INGESTION_HISTORY]: {
    label: 'Ingestion History',
    description: 'Timeline heatmap of batch ingestions',
    canSubscribe: false, // Source - no upstream
    canPublish: true,    // Publishes batch selection
    icon: 'bi-calendar-range',
    defaultSize: { w: 6, h: 4 },
  },
  [FBL_TILE_TYPES.MODULE_SCORECARD]: {
    label: 'Module Scorecard',
    description: 'Full/Partial/Miss breakdown by module',
    canSubscribe: true,  // Subscribes to batch selection
    canPublish: true,    // Publishes drill-down (match type)
    icon: 'bi-clipboard-data',
    defaultSize: { w: 4, h: 4 },
  },
  [FBL_TILE_TYPES.CODESET_EXPLORER]: {
    label: 'Codeset Explorer',
    description: 'Top CPT+ICD combinations by count',
    canSubscribe: true,  // Subscribes to scorecard drill
    canPublish: true,    // Publishes codeset selection
    icon: 'bi-table',
    defaultSize: { w: 6, h: 4 },
  },
  [FBL_TILE_TYPES.CODESET_DETAIL]: {
    label: 'Codeset Detail',
    description: 'CMX predictions for a selected codeset',
    canSubscribe: true,  // Subscribes to codeset selection
    canPublish: false,   // Sink - no downstream
    icon: 'bi-card-list',
    defaultSize: { w: 4, h: 4 },
  },
};

/**
 * Get all tile types that can be added dynamically
 */
export function getAddableTiles() {
  return Object.entries(FBL_TILE_CAPABILITIES).map(([type, caps]) => ({
    type,
    ...caps,
  }));
}

/**
 * Get tile info by type
 */
export function getTileInfo(type) {
  return FBL_TILE_CAPABILITIES[type] || null;
}

