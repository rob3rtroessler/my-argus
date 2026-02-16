/**
 * Tile Registry & Capabilities
 * 
 * Defines the constraints for the Dynamic Wiring system.
 */

export const TILE_TYPES = {
    SUMMARY: 'SUMMARY',
    EXPLORER: 'EXPLORER',
    SLICER: 'SLICER',
    CASE_LIST: 'CASE_LIST',
    KALEIDOSCOPE: 'KALEIDOSCOPE'
};

export const TILE_CAPABILITIES = {
    [TILE_TYPES.SUMMARY]: {
        label: 'Coding Quality Summary',
        canSubscribe: false, // Source (Beginning of chain)
        canPublish: true,
        icon: 'bi-bar-chart-fill'
    },
    [TILE_TYPES.EXPLORER]: {
        label: 'Coding Quality Explorer',
        canSubscribe: true,
        canPublish: true, // Transform (Middle of chain)
        icon: 'bi-scatter-chart'
    },
    [TILE_TYPES.SLICER]: {
        label: 'Slicer',
        canSubscribe: true,
        canPublish: true, // Transform
        icon: 'bi-funnel'
    },
    [TILE_TYPES.CASE_LIST]: {
        label: 'Case List',
        canSubscribe: true,
        canPublish: false, // Sink (End of chain)
        icon: 'bi-table'
    },
    [TILE_TYPES.KALEIDOSCOPE]: {
        label: 'Kaleidoscope',
        canSubscribe: false, // Meta tile - does NOT participate in filter chain
        canPublish: false,   // Meta tile - manages configurations, not case filters
        isMeta: true,        // Flag to exclude from connection UI entirely
        icon: 'bi-gem'
    }
};

