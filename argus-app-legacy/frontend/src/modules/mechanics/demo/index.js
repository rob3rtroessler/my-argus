// Demo Module - Interactive dashboard presentations
export { DemoProvider, useDemo } from './context/DemoContext';
export { default as DemoControls } from './components/DemoControls';
export { default as DemoOverlay } from './components/DemoOverlay';
export { default as DemoManagerModal } from './components/DemoManagerModal';
export { loadDemo, getAvailableDemos, validateDemo } from './utils/demoLoader';
export { useDemoTiles } from './hooks/useDemoTiles';

// Demo Builder
export { DemoBuilderProvider, useDemoBuilder } from './context/DemoBuilderContext';
export { default as BuilderTopbarControls } from './components/BuilderTopbarControls';
export { default as FloatingBuilderPanel } from './components/FloatingBuilderPanel';
export { default as DemoBuilderOverlay } from './components/DemoBuilderOverlay';
