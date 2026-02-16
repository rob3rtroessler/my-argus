// Demo Loader - Load and validate demo configurations
import emAnalyticsIntro from '../demos/em-analytics-intro.json';

// Registry of available demos
const DEMO_REGISTRY = {
  'em-analytics-intro': emAnalyticsIntro,
  // Add more demos here as they're created
};

// Default demo ID for each module
export const DEFAULT_DEMO_ID = 'em-analytics-intro';

/**
 * Load a demo by ID (checks localStorage first, then registry)
 * @param {string} demoId - Demo identifier
 * @returns {object|null} Demo configuration or null if not found
 */
export const loadDemo = (demoId) => {
  // First, check localStorage
  try {
    const demosIndex = JSON.parse(localStorage.getItem('demos-index') || '[]');
    const indexEntry = demosIndex.find(d => d.id === demoId);
    
    if (indexEntry) {
      const demoData = localStorage.getItem(indexEntry.storageKey);
      if (demoData) {
        return JSON.parse(demoData);
      }
    }
  } catch (err) {
    console.error('Error loading from localStorage:', err);
  }
  
  // Fall back to registry (file-based demos)
  const demo = DEMO_REGISTRY[demoId];
  if (!demo) {
    console.error(`Demo not found: ${demoId}`);
    return null;
  }
  return demo;
};

/**
 * Get all available demos
 * @returns {Array} List of demo metadata
 */
export const getAvailableDemos = () => {
  return Object.values(DEMO_REGISTRY).map(demo => ({
    id: demo.id,
    name: demo.name,
    description: demo.description,
    module: demo.module,
  }));
};

/**
 * Validate demo configuration
 * @param {object} demo - Demo configuration
 * @returns {boolean} True if valid
 */
export const validateDemo = (demo) => {
  if (!demo || typeof demo !== 'object') return false;
  if (!demo.id || !demo.name || !demo.slides) return false;
  if (!Array.isArray(demo.slides) || demo.slides.length === 0) return false;
  
  // Validate each slide
  for (const slide of demo.slides) {
    if (!slide.id || !slide.name) return false;
    if (!Array.isArray(slide.tiles)) return false;
    // Tiles can be empty (for intro slides with just text)
  }
  
  return true;
};
