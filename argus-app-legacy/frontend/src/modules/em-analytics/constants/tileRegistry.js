/**
 * E/M Analytics Tile Registry & Capabilities
 * 
 * Defines tile types and their data flow constraints.
 */

export const EM_TILE_TYPES = {
  EXPLORER: 'EM_EXPLORER',
  PROVIDER_LIST: 'EM_PROVIDER_LIST',
  SPECIALTY_LIST: 'EM_SPECIALTY_LIST',
  SUMMARY: 'EM_SUMMARY',
};

export const EM_TILE_CAPABILITIES = {
  [EM_TILE_TYPES.EXPLORER]: {
    label: 'E/M Explorer',
    canSubscribe: true,  // Can receive from Summary / Specialty
    canPublish: true,    // Publishes selected providers to Provider List
    icon: 'bi-scatter-chart',
  },
  [EM_TILE_TYPES.PROVIDER_LIST]: {
    label: 'Provider Breakdown',
    canSubscribe: true,  // Receives from Explorer
    canPublish: false,   // Sink - end of chain
    icon: 'bi-table',
  },
  [EM_TILE_TYPES.SPECIALTY_LIST]: {
    label: 'Specialty Breakdown',
    canSubscribe: false, // Source - receives from E/M Data
    canPublish: true,    // Publishes specialty filter to context
    icon: 'bi-building',
  },
  [EM_TILE_TYPES.SUMMARY]: {
    label: 'E/M Summary',
    canSubscribe: false, // Source - receives from E/M Data
    canPublish: true,    // Feeds Explorer & Providers
    icon: 'bi-bar-chart',
  },
};
