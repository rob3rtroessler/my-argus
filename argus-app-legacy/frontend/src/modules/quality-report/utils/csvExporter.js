// CSV Export utility for Quality Report

/**
 * Safely stringify array or object fields for CSV
 */
const stringifyField = (value) => {
  if (value === null || value === undefined) return '';
  if (Array.isArray(value)) return JSON.stringify(value);
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
};

/**
 * Export cases to CSV file with comprehensive columns
 * @param {Array} cases - Array of case objects
 * @param {string} ruleId - Current rule ID for filename
 */
export const exportCasesToCSV = (cases, ruleId) => {
  if (!cases || cases.length === 0) {
    console.warn('No cases to export');
    return;
  }

  // Column definitions: [header, dataField]
  const columns = [
    ['case_id', 'case_id'],
    ['rule_id', 'rule_id'],
    ['service_line', 'service_line'],
    ['health_system', 'health_system'],
    ['tenant', 'tenant'],
    ['case_category', 'case_category'],
    ['note', 'note'],
    ['gender', 'gender'],
    ['date_of_birth', 'date_of_birth'],
    ['date_of_service', 'date_of_service'],
    ['reason_for_visit', 'reason_for_visit'],
    ['exam_description', 'exam_description'],
    ['icd_v1', 'icd_v1'],
    ['cpt_v1', 'cpt_v1'],
    ['modifier_v1', 'modifier_v1'],
    // ['Predicted CPT', 'cpt_predicted'],
    // ['Audited CPT', 'cpt_audited'],
    // ['Predicted ICD', 'icd_predicted'],
    // ['Audited ICD', 'icd_audited'],
    // ['Modifier Predicted', 'modifier_predicted'],
    // ['Modifier Audited', 'modifier_audited'],
    ['icd_rubric_points', 'icd_rubric_points'],
    ['cpt_rubric_points', 'cpt_rubric_points'],
    ['modifier_rubric_points', 'modifier_rubric_points'],
    ['total_rubric_points', 'total_rubric_points'],
    ['icd_acceptability', 'icd_acceptability'],
    ['cpt_acceptability', 'cpt_acceptability'],
    ['modifier_acceptability', 'modifier_acceptability'],
    ['total_acceptability', 'total_acceptability'],
  ];

  const headers = columns.map(([header]) => header);

  const rows = cases.map(c => 
    columns.map(([, field]) => stringifyField(c[field]))
  );

  const csvContent = [headers, ...rows]
    .map(row => row.map(cell => `"${String(cell).replace(/"/g, '""')}"`).join(','))
    .join('\n');

  const blob = new Blob([csvContent], { type: 'text/csv;charset=utf-8;' });
  const url = window.URL.createObjectURL(blob);
  
  const link = document.createElement('a');
  link.href = url;
  link.download = `quality-report-${ruleId || 'export'}-${new Date().toISOString().split('T')[0]}.csv`;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  window.URL.revokeObjectURL(url);
};

/**
 * Download helper for any blob
 */
export const downloadBlob = (content, filename, mimeType) => {
  const blob = new Blob([content], { type: mimeType });
  const url = window.URL.createObjectURL(blob);
  
  const link = document.createElement('a');
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  document.body.removeChild(link);
  window.URL.revokeObjectURL(url);
};
