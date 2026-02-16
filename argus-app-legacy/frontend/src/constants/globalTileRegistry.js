/**
 * Global Tile Registry
 * 
 * Combines tile capabilities from all modules for the connection UI.
 * This is used by InTileConnectionView to determine which tiles can publish/subscribe.
 */

// Import from individual modules
import { TILE_TYPES, TILE_CAPABILITIES } from '@/modules/coding-quality/constants/tileRegistry';
import { QR_TILE_TYPES, QR_TILE_CAPABILITIES } from '@/modules/quality-report/constants/tileRegistry';
import { EM_TILE_TYPES, EM_TILE_CAPABILITIES } from '@/modules/em-analytics/constants/tileRegistry';

// Merge all tile types
export const GLOBAL_TILE_TYPES = {
  ...TILE_TYPES,
  ...QR_TILE_TYPES,
  ...EM_TILE_TYPES,
};

// Merge all tile capabilities
export const GLOBAL_TILE_CAPABILITIES = {
  ...TILE_CAPABILITIES,
  ...QR_TILE_CAPABILITIES,
  ...EM_TILE_CAPABILITIES,
};

export default GLOBAL_TILE_CAPABILITIES;

