/**
 * Customer Validation Module
 * 
 * Customer-facing module for validating Codametrix's coding quality rubric.
 * Displays curated benchmark cases for customer review and agreement.
 */

// API hooks
export { useValidationCases, useValidationSummary } from './api/queries';

// Components
export { default as ValidationExplorerTile } from './components/ValidationExplorerTile';
export { default as ValidationCaseListTile } from './components/ValidationCaseListTile';
export { default as ValidationExplorerSettings } from './components/explorer/ValidationExplorerSettings';
export { default as ValidationCaseModal } from './components/case-detail/ValidationCaseModal';

// Constants
export { CV_TILE_TYPES, CV_TILE_DEFINITIONS } from './constants/tileRegistry';
export { VALIDATION_EXPLORER_FIELDS } from './constants/schema';

// Page
export { default as CustomerValidationPage } from './pages/CustomerValidationPage';

