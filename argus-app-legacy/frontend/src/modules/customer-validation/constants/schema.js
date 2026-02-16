/**
 * Field definitions for Customer Validation Explorer
 * 
 * HORIZONTAL LAYOUT: X = scores (left to right), Y = categories (grouped by service line)
 * Based on actual table schema: dev.argus.silver_coding_quality_constitution_cases
 * Note: Some fields are derived (e.g., severity from total_rubric_points)
 */

export const VALIDATION_EXPLORER_FIELDS = {
  // X-Axis options (numerical - scores on horizontal axis, left=low, right=high)
  xAxis: [
    { value: 'total_rubric_points', label: 'Total Score', type: 'numerical' },
    { value: 'icd_rubric_points', label: 'ICD Score', type: 'numerical' },
    { value: 'cpt_rubric_points', label: 'CPT Score', type: 'numerical' },
    { value: 'modifier_rubric_points', label: 'Modifier Score', type: 'numerical' },
    { value: 'total_rubric_deductions', label: 'Total Deductions', type: 'numerical' },
    { value: 'icd_rubric_deductions', label: 'ICD Deductions', type: 'numerical' },
    { value: 'cpt_rubric_deductions', label: 'CPT Deductions', type: 'numerical' },
  ],
  
  // Y-Axis options (categorical - grouped within service line zones with horizontal separators)
  yAxis: [
    { value: 'case_category', label: 'Case Category', type: 'categorical' },
    { value: '_severity', label: 'Severity (derived)', type: 'categorical' },
    { value: 'total_acceptability', label: 'Acceptability', type: 'categorical' },
    { value: 'health_system', label: 'Health System', type: 'categorical' },
    { value: 'tenant', label: 'Tenant', type: 'categorical' },
    { value: 'gender', label: 'Gender', type: 'categorical' },
    { value: 'evaluation_type', label: 'Evaluation Type', type: 'categorical' },
    { value: 'icd_highest_legacy_error', label: 'ICD Error Category', type: 'categorical' },
    { value: 'cpt_highest_legacy_error', label: 'CPT Error Category', type: 'categorical' },
  ],
  
  // Color options (categorical only)
  color: [
    { value: '_severity', label: 'Severity (derived)', type: 'categorical' },
    { value: 'service_line', label: 'Service Line', type: 'categorical' },
    { value: 'case_category', label: 'Case Category', type: 'categorical' },
    { value: 'total_acceptability', label: 'Acceptability', type: 'categorical' },
    { value: 'health_system', label: 'Health System', type: 'categorical' },
    { value: 'gender', label: 'Gender', type: 'categorical' },
    { value: 'icd_highest_legacy_error', label: 'ICD Error Category', type: 'categorical' },
    { value: 'cpt_highest_legacy_error', label: 'CPT Error Category', type: 'categorical' },
  ],
  
  // Size options
  size: [
    { value: 'count', label: 'Count (aggregated)' },
    { value: 'fixed', label: 'Fixed Size' },
    { value: 'total_rubric_deductions', label: 'Total Deductions' },
    { value: 'icd_rubric_deductions', label: 'ICD Deductions' },
    { value: 'cpt_rubric_deductions', label: 'CPT Deductions' },
  ]
};

