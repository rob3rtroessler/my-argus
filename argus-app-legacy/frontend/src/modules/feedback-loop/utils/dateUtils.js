/**
 * Date Utilities for Feedback Loop Module
 * 
 * Provides consistent date parsing, formatting, and aggregation functions.
 * All dates are handled as LOCAL time to avoid UTC timezone shifts.
 * 
 * @module feedback-loop/utils/dateUtils
 */

/**
 * Parse a date string as LOCAL time (not UTC).
 * 
 * JavaScript's `new Date("2026-01-01")` parses as UTC midnight,
 * which shifts to the previous day in US timezones.
 * This function ensures dates are interpreted as local midnight.
 * 
 * @param {string} dateStr - Date string in "YYYY-MM-DD" format
 * @returns {Date} Date object in local time
 * 
 * @example
 * parseLocalDate("2026-01-15") // → Jan 15, 2026 00:00:00 local
 */
export function parseLocalDate(dateStr) {
  if (!dateStr) return new Date();
  const [year, month, day] = dateStr.split('-').map(Number);
  return new Date(year, month - 1, day); // month is 0-indexed
}

/**
 * Format a date for display.
 * 
 * @param {Date|string} date - Date object or string
 * @param {'short'|'medium'|'long'|'iso'} format - Output format
 * @returns {string} Formatted date string
 * 
 * @example
 * formatDate(new Date(2026, 0, 15), 'short')  // → "Jan 15"
 * formatDate(new Date(2026, 0, 15), 'medium') // → "Jan 15, 2026"
 * formatDate(new Date(2026, 0, 15), 'iso')    // → "2026-01-15"
 */
export function formatDate(date, format = 'short') {
  const d = typeof date === 'string' ? parseLocalDate(date) : date;
  
  const months = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 
                  'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  
  const month = months[d.getMonth()];
  const day = d.getDate();
  const year = d.getFullYear();
  
  switch (format) {
    case 'short':
      return `${month} ${day}`;
    case 'medium':
      return `${month} ${day}, ${year}`;
    case 'long':
      return d.toLocaleDateString('en-US', { 
        weekday: 'short', month: 'short', day: 'numeric', year: 'numeric' 
      });
    case 'iso':
      return `${year}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`;
    default:
      return `${month} ${day}`;
  }
}

/**
 * Get the Monday of the week containing the given date (ISO week).
 * 
 * @param {Date} date - Input date
 * @returns {Date} Monday of that week
 */
export function getWeekStart(date) {
  const d = new Date(date);
  const day = d.getDay();
  const diff = day === 0 ? -6 : 1 - day; // Monday = 1, Sunday = 0 → -6
  d.setDate(d.getDate() + diff);
  return d;
}

/**
 * Get the first day of the month containing the given date.
 * 
 * @param {Date} date - Input date
 * @returns {Date} First day of that month
 */
export function getMonthStart(date) {
  return new Date(date.getFullYear(), date.getMonth(), 1);
}

/**
 * Aggregate batches by time period (day, week, or month).
 * 
 * @param {Array} batches - Array of batch objects with `date` property
 * @param {'day'|'week'|'month'} mode - Aggregation mode
 * @returns {Array} Aggregated batches with `batchCount` property
 */
export function aggregateBatches(batches, mode) {
  if (mode === 'day') {
    // Day mode: no aggregation, just add batchCount = 1
    return batches.map(b => ({
      ...b,
      batchDate: parseLocalDate(b.date),
      batchCount: 1,
    }));
  }
  
  const grouped = new Map();
  
  batches.forEach(batch => {
    const d = parseLocalDate(batch.date);
    let key;
    let periodStart;
    
    if (mode === 'week') {
      periodStart = getWeekStart(d);
      key = formatDate(periodStart, 'iso');
    } else if (mode === 'month') {
      periodStart = getMonthStart(d);
      key = formatDate(periodStart, 'iso');
    }
    
    if (!grouped.has(key)) {
      grouped.set(key, {
        date: key,
        batchDate: periodStart,
        batchCount: 0,
        // Initialize all numeric fields to 0
        total_count: 0,
        auto_total: 0,
        auto_full: 0,
        auto_partial: 0,
        auto_miss: 0,
        auto_revisions: 0,
        manual_total: 0,
        manual_full: 0,
        manual_partial: 0,
        manual_miss: 0,
        // 8 auto categories
        auto_cpt_match_picd_match_icds_match: 0,
        auto_cpt_match_picd_miss_icds_match: 0,
        auto_cpt_match_picd_match_icds_miss: 0,
        auto_cpt_match_picd_miss_icds_miss: 0,
        auto_cpt_miss_picd_match_icds_match: 0,
        auto_cpt_miss_picd_miss_icds_match: 0,
        auto_cpt_miss_picd_match_icds_miss: 0,
        auto_cpt_miss_picd_miss_icds_miss: 0,
        // 8 manual categories
        manual_cpt_match_picd_match_icds_match: 0,
        manual_cpt_match_picd_miss_icds_match: 0,
        manual_cpt_match_picd_match_icds_miss: 0,
        manual_cpt_match_picd_miss_icds_miss: 0,
        manual_cpt_miss_picd_match_icds_match: 0,
        manual_cpt_miss_picd_miss_icds_match: 0,
        manual_cpt_miss_picd_match_icds_miss: 0,
        manual_cpt_miss_picd_miss_icds_miss: 0,
      });
    }
    
    const agg = grouped.get(key);
    agg.batchCount += 1;
    
    // Sum all numeric fields
    const numericFields = [
      'total_count', 'auto_total', 'auto_full', 'auto_partial', 'auto_miss', 'auto_revisions',
      'manual_total', 'manual_full', 'manual_partial', 'manual_miss',
      'auto_cpt_match_picd_match_icds_match', 'auto_cpt_match_picd_miss_icds_match',
      'auto_cpt_match_picd_match_icds_miss', 'auto_cpt_match_picd_miss_icds_miss',
      'auto_cpt_miss_picd_match_icds_match', 'auto_cpt_miss_picd_miss_icds_match',
      'auto_cpt_miss_picd_match_icds_miss', 'auto_cpt_miss_picd_miss_icds_miss',
      'manual_cpt_match_picd_match_icds_match', 'manual_cpt_match_picd_miss_icds_match',
      'manual_cpt_match_picd_match_icds_miss', 'manual_cpt_match_picd_miss_icds_miss',
      'manual_cpt_miss_picd_match_icds_match', 'manual_cpt_miss_picd_miss_icds_match',
      'manual_cpt_miss_picd_match_icds_miss', 'manual_cpt_miss_picd_miss_icds_miss',
    ];
    
    numericFields.forEach(field => {
      agg[field] += batch[field] || 0;
    });
  });
  
  return Array.from(grouped.values()).sort((a, b) => a.batchDate - b.batchDate);
}

/**
 * Calculate the date extent (min/max) from an array of batches.
 * 
 * @param {Array} batches - Array of batch objects with `batchDate` property
 * @returns {{min: Date, max: Date}} Date extent
 */
export function getDateExtent(batches) {
  if (!batches || batches.length === 0) {
    const now = new Date();
    return { min: now, max: now };
  }
  
  let min = batches[0].batchDate;
  let max = batches[0].batchDate;
  
  batches.forEach(b => {
    if (b.batchDate < min) min = b.batchDate;
    if (b.batchDate > max) max = b.batchDate;
  });
  
  return { min, max };
}

/**
 * Get a time window cutoff date based on mode.
 * 
 * @param {Date} maxDate - The latest date in the data
 * @param {'day'|'week'|'month'} mode - Aggregation mode
 * @returns {Date|null} Cutoff date, or null for no cutoff
 */
export function getTimeWindowCutoff(maxDate, mode) {
  if (mode === 'month') {
    return null; // Show all data in month mode
  }
  
  const cutoff = new Date(maxDate);
  
  if (mode === 'week') {
    cutoff.setMonth(cutoff.getMonth() - 6); // 6 months for week view
  } else if (mode === 'day') {
    cutoff.setMonth(cutoff.getMonth() - 2); // 2 months for day view
  }
  
  return cutoff;
}

/**
 * Generate date ticks for timeline axis.
 * 
 * @param {Date} minDate - Start date
 * @param {Date} maxDate - End date
 * @param {'day'|'week'|'month'} mode - Aggregation mode
 * @returns {Array<{date: Date, label: string}>} Array of tick objects
 */
export function generateDateTicks(minDate, maxDate, mode) {
  const ticks = [];
  const current = new Date(minDate);
  
  if (mode === 'month') {
    // Monthly ticks
    current.setDate(1);
    while (current <= maxDate) {
      ticks.push({
        date: new Date(current),
        label: formatDate(current, 'short'),
      });
      current.setMonth(current.getMonth() + 1);
    }
  } else if (mode === 'week') {
    // Weekly ticks (Mondays)
    const monday = getWeekStart(current);
    while (monday <= maxDate) {
      ticks.push({
        date: new Date(monday),
        label: formatDate(monday, 'short'),
      });
      monday.setDate(monday.getDate() + 7);
    }
  } else {
    // Daily ticks (show every 7 days for readability)
    while (current <= maxDate) {
      ticks.push({
        date: new Date(current),
        label: formatDate(current, 'short'),
      });
      current.setDate(current.getDate() + 7);
    }
  }
  
  return ticks;
}

