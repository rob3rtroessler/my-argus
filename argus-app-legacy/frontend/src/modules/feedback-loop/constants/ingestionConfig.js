/**
 * Configuration constants for Ingestion & Summary visualization.
 * 
 * @module feedback-loop/constants/ingestionConfig
 */

/**
 * Layout configuration
 */
export const LAYOUT = {
  // Row heights
  expandedRowHeight: 44,    // Full detail row
  collapsedRowHeight: 16,   // Compact row
  
  // Spacing
  rowGap: 2,
  sectionGap: 12,
  
  // Circle sizing (batch volume)
  minRadius: 3,
  maxRadius: 14,
  
  // Fingerprint sizing
  fingerprintBarWidth: 5,
  fingerprintBarGap: 1,
  fingerprintHeight: 12,
  miniFingerprintHeight: 8,
  
  // Timeline
  timelineMinWidth: 300,
  batchCountFontSize: 8,
  
  // Summary panel
  summaryMinWidth: 280,
  pillHeight: 16,
  pillRadius: 4,
};

/**
 * Color palette
 */
export const COLORS = {
  // Brand
  purple: '#7e57c2',
  purpleLight: 'rgba(126, 87, 194, 0.12)',
  purpleMedium: 'rgba(126, 87, 194, 0.25)',
  
  // Case status
  auto: '#336B7F',       // Teal for automated
  manual: '#BE9E90',     // Tan for manual
  
  // Match quality
  perfect: '#28a745',    // Green - no revision needed
  revision: '#ff9800',   // Orange - revision needed
  opportunity: '#7e57c2', // Purple - opportunity to automate
  miss: '#dc3545',       // Red - total miss
  
  // UI elements
  chainBase: '#d5d9de',
  chainSelected: '#7e57c2',
  chainHover: '#b39ddb',
  
  circleUnselFill: '#e8eaed',
  circleUnselStroke: '#b5bcc4',
  circleSelFill: '#ffffff',
  circleSelStroke: '#7e57c2',
  
  // Background
  rowBg: '#ffffff',
  rowBgAlt: '#fafbfc',
  rowBgHover: '#f5f5f5',
  rowBgExpanded: '#faf8ff',
  
  // Text
  textPrimary: '#333333',
  textSecondary: '#666666',
  textMuted: '#999999',
  
  // Service line pills
  slRadiology: { bg: '#e3f2fd', border: '#bbdefb', text: '#1976d2' },
  slPathology: { bg: '#fce4ec', border: '#f8bbd0', text: '#c2185b' },
  slDefault: { bg: '#f5f5f5', border: '#e0e0e0', text: '#616161' },
};

/**
 * Fingerprint bar definitions
 */
export const FINGERPRINT_BARS = {
  auto: [
    { key: 'auto_cpt_match_picd_match_icds_match', label: 'Perfect', short: 'CPT✓PICD✓ICD✓', isPerfect: true },
    { key: 'auto_cpt_match_picd_miss_icds_match', label: 'PICD Miss', short: 'CPT✓PICD✗ICD✓', isPerfect: false },
    { key: 'auto_cpt_match_picd_match_icds_miss', label: 'ICD Miss', short: 'CPT✓PICD✓ICD✗', isPerfect: false },
    { key: 'auto_cpt_match_picd_miss_icds_miss', label: 'Only CPT', short: 'CPT✓PICD✗ICD✗', isPerfect: false },
    { key: 'auto_cpt_miss_picd_match_icds_match', label: 'CPT Miss', short: 'CPT✗PICD✓ICD✓', isPerfect: false },
    { key: 'auto_cpt_miss_picd_miss_icds_match', label: 'Only ICD', short: 'CPT✗PICD✗ICD✓', isPerfect: false },
    { key: 'auto_cpt_miss_picd_match_icds_miss', label: 'Only PICD', short: 'CPT✗PICD✓ICD✗', isPerfect: false },
    { key: 'auto_cpt_miss_picd_miss_icds_miss', label: 'Total Miss', short: 'CPT✗PICD✗ICD✗', isPerfect: false },
  ],
  manual: [
    { key: 'manual_cpt_match_picd_match_icds_match', label: 'Perfect', short: 'CPT✓PICD✓ICD✓', isPerfect: true },
    { key: 'manual_cpt_match_picd_miss_icds_match', label: 'PICD Miss', short: 'CPT✓PICD✗ICD✓', isPerfect: false },
    { key: 'manual_cpt_match_picd_match_icds_miss', label: 'ICD Miss', short: 'CPT✓PICD✓ICD✗', isPerfect: false },
    { key: 'manual_cpt_match_picd_miss_icds_miss', label: 'Only CPT', short: 'CPT✓PICD✗ICD✗', isPerfect: false },
    { key: 'manual_cpt_miss_picd_match_icds_match', label: 'CPT Miss', short: 'CPT✗PICD✓ICD✓', isPerfect: false },
    { key: 'manual_cpt_miss_picd_miss_icds_match', label: 'Only ICD', short: 'CPT✗PICD✗ICD✓', isPerfect: false },
    { key: 'manual_cpt_miss_picd_match_icds_miss', label: 'Only PICD', short: 'CPT✗PICD✓ICD✗', isPerfect: false },
    { key: 'manual_cpt_miss_picd_miss_icds_miss', label: 'Total Miss', short: 'CPT✗PICD✗ICD✗', isPerfect: false },
  ],
};

/**
 * Get service line color scheme
 */
export function getServiceLineColors(sl) {
  const normalized = (sl || '').toLowerCase();
  if (normalized.includes('radiology') || normalized.includes('rad')) {
    return COLORS.slRadiology;
  }
  if (normalized.includes('pathology') || normalized.includes('path')) {
    return COLORS.slPathology;
  }
  return COLORS.slDefault;
}

/**
 * Format large numbers with K/M suffix
 */
export function formatCount(n) {
  if (n >= 1000000) return `${(n / 1000000).toFixed(1)}M`;
  if (n >= 1000) return `${(n / 1000).toFixed(1)}K`;
  return String(n);
}

/**
 * Format percentage
 */
export function formatPct(n, decimals = 0) {
  return `${n.toFixed(decimals)}%`;
}

