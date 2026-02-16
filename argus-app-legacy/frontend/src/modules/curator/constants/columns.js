/**
 * Column definitions for the Curator module.
 * These match the backend HIERARCHY_DIMS from gold_argus_curator_hierarchy.
 */

export const AVAILABLE_COLUMNS = [
  {
    columnName: 'health_system_code',
    displayText: 'Health System',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'service_line',
    displayText: 'Service Line',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'automation_category',
    displayText: 'Automation Category',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'case_status',
    displayText: 'Case Status',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'automation_eligible',
    displayText: 'Automation Eligible',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'fbl_match_status',
    displayText: 'FBL Match Status',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'pre_prediction_process_reason',
    displayText: 'Pre-Prediction Reason',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'ml_pipeline_version',
    displayText: 'ML Pipeline Version',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'flag_fbl_scit_procedures_match',
    displayText: 'Procedure Match',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'flag_fbl_scit_diagnoses_match',
    displayText: 'Diagnosis Match',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'patient_gender',
    displayText: 'Gender',
    isPhi: false,
    isTooDetailed: false,
    filterType: 'default',
    loadingTime: 'fast',
  },
  {
    columnName: 'coder_name',
    displayText: 'Coder',
    isPhi: false,
    isTooDetailed: true,
    filterType: 'search',
    loadingTime: 'slow',
  },
  {
    columnName: 'date_of_service',
    displayText: 'Date of Service',
    isPhi: false,
    isTooDetailed: true,
    filterType: 'date_range',
    loadingTime: 'slow',
  },
];

/**
 * Default hierarchy for new explorations.
 */
export const DEFAULT_HIERARCHY = [
  'health_system_code',
  'service_line',
  'automation_category',
];

/**
 * Get column info by column name.
 */
export function getColumnInfo(columnName) {
  return AVAILABLE_COLUMNS.find(c => c.columnName === columnName);
}

/**
 * Get display text for a column.
 */
export function getColumnDisplayText(columnName) {
  const col = getColumnInfo(columnName);
  return col ? col.displayText : columnName;
}
