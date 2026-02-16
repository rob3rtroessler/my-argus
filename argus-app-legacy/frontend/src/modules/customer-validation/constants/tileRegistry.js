/**
 * Tile type definitions for Customer Validation module
 */

export const CV_TILE_TYPES = {
  EXPLORER: 'cv_explorer',
  CASE_LIST: 'cv_case_list',
};

export const CV_TILE_DEFINITIONS = {
  [CV_TILE_TYPES.EXPLORER]: {
    type: CV_TILE_TYPES.EXPLORER,
    label: 'Validation Explorer',
    icon: 'bi-scatter-chart',
    canPublish: true,
    canSubscribe: false,
    description: 'Scatter plot visualization of validation cases grouped by service line',
  },
  [CV_TILE_TYPES.CASE_LIST]: {
    type: CV_TILE_TYPES.CASE_LIST,
    label: 'Validation Case List',
    icon: 'bi-list-ul',
    canPublish: false,
    canSubscribe: true,
    description: 'Table of validation cases with sorting and filtering',
  },
};

