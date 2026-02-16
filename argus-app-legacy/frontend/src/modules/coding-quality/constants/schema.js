// Field definitions for Explorer axes
export const EXPLORER_FIELDS = {
  // X-Axis options (categorical - for grouping/comparing)
  xAxis: [
    { value: 'overall_final_category', label: 'Severity (Overall)', type: 'categorical' },
    { value: 'icd_final_category', label: 'Severity (ICD)', type: 'categorical' },
    { value: 'cpt_final_category', label: 'Severity (CPT)', type: 'categorical' },
    { value: 'modifier_final_category', label: 'Severity (Modifier)', type: 'categorical' },
    { value: 'new_acceptability', label: 'Acceptability', type: 'categorical' },
    { value: 'case_category', label: 'Case Category', type: 'categorical' },
    { value: 'gender', label: 'Gender', type: 'categorical' },
  ],
  
  // Y-Axis options (numerical - for measuring)
  yAxis: [
    { value: 'total_new_score', label: 'Total Score', type: 'numerical' },
    { value: 'icd_new_score', label: 'ICD Score', type: 'numerical' },
    { value: 'cpt_new_score', label: 'CPT Score', type: 'numerical' },
    { value: 'modifier_new_score', label: 'Modifier Score', type: 'numerical' },
    { value: 'metrics.detail.icd.precision', label: 'ICD Precision', type: 'numerical', nested: true },
    { value: 'metrics.detail.icd.recall', label: 'ICD Recall', type: 'numerical', nested: true },
    { value: 'metrics.detail.icd.f1', label: 'ICD F1', type: 'numerical', nested: true },
    { value: 'metrics.detail.cpt.precision', label: 'CPT Precision', type: 'numerical', nested: true },
    { value: 'metrics.detail.cpt.recall', label: 'CPT Recall', type: 'numerical', nested: true },
    { value: 'metrics.detail.cpt.f1', label: 'CPT F1', type: 'numerical', nested: true },
    { value: 'metrics.fp', label: 'False Positives', type: 'numerical', nested: true },
    { value: 'metrics.fn', label: 'False Negatives', type: 'numerical', nested: true },
  ],
  
  // Color options (categorical only)
  color: [
    { value: 'overall_final_category', label: 'Severity (Overall)', type: 'categorical' },
    { value: 'icd_final_category', label: 'Severity (ICD)', type: 'categorical' },
    { value: 'cpt_final_category', label: 'Severity (CPT)', type: 'categorical' },
    { value: 'modifier_final_category', label: 'Severity (Modifier)', type: 'categorical' },
    { value: 'new_acceptability', label: 'Acceptability', type: 'categorical' },
    { value: 'case_category', label: 'Case Category', type: 'categorical' },
    { value: 'gender', label: 'Gender', type: 'categorical' },
  ],
  
  // Size options
  size: [
    { value: 'count', label: 'Count (aggregated)' },
    { value: 'fixed', label: 'Fixed Size' },
    { value: 'metrics.fp', label: 'False Positives', nested: true },
    { value: 'metrics.fn', label: 'False Negatives', nested: true },
  ]
};

// Legacy - keep for backward compatibility with other components
export const CODING_QUALITY_FIELDS = [
  ...EXPLORER_FIELDS.xAxis,
  ...EXPLORER_FIELDS.yAxis.filter(f => !f.nested),
];

