// useDemoTiles - Hook for pages to get tile configuration from current demo slide
import { useDemo } from '../context/DemoContext';

/**
 * Get tiles to render based on demo state
 * 
 * Pages should use this to determine which tiles to show:
 * - If demo is playing: Use tiles from current slide
 * - If demo is not playing: Use normal tiles
 * 
 * @param {Array} normalTiles - Regular tiles when not in demo mode
 * @returns {Array} Tiles to render
 * 
 * @example
 * const normalTiles = [...]; // Your regular tiles
 * const tiles = useDemoTiles(normalTiles);
 * return <GridContainer tiles={tiles} />;
 */
export const useDemoTiles = (normalTiles) => {
  const { isPlaying, currentSlide } = useDemo();
  
  if (!isPlaying || !currentSlide) {
    return normalTiles;
  }
  
  // Convert demo slide tiles to GridContainer format
  const demoTiles = currentSlide.tiles?.map(tile => ({
    i: tile.id,
    type: tile.type,
    title: tile.title || tile.type,
    x: tile.position.x,
    y: tile.position.y,
    w: tile.position.w,
    h: tile.position.h,
    // Add any other props needed by GridContainer
  })) || [];
  
  return demoTiles;
};
