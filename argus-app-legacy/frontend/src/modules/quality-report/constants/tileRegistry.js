/**
 * Tile Registry for Quality Report Module
 * 
 * Note: We reuse EXPLORER and CASE_LIST types from coding-quality
 * Only the SUMMARY tile is new.
 */

export const QR_TILE_TYPES = {
  SUMMARY: 'QR_SUMMARY',
  EXPLORER: 'EXPLORER',        // Reused from coding-quality
  CASE_LIST: 'CASE_LIST',      // Reused from coding-quality
};

export const QR_TILE_CAPABILITIES = {
  [QR_TILE_TYPES.SUMMARY]: {
    label: 'Summary',
    canSubscribe: false,  // Source (Beginning of chain)
    canPublish: true,
    icon: 'bi-file-earmark-bar-graph'
  },
  [QR_TILE_TYPES.EXPLORER]: {
    label: 'Case Explorer',
    canSubscribe: true,
    canPublish: true,  // Transform (Middle of chain)
    icon: 'bi-scatter-chart'
  },
  [QR_TILE_TYPES.CASE_LIST]: {
    label: 'Case List',
    canSubscribe: true,
    canPublish: false,  // Sink (End of chain)
    icon: 'bi-table'
  },
};

