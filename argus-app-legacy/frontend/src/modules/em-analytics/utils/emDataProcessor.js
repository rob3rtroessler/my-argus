// E/M Data Processor
// Client-side aggregation and filtering utilities

/**
 * Aggregate raw EM data by provider or coder
 * 
 * @param {Array} rawData - Raw data from API
 * @param {string} groupBy - 'provider' or 'coder'
 * @param {object} filters - Filter options
 * @returns {Array} Aggregated data
 */
export const aggregateEMData = (rawData, groupBy = 'provider', filters = {}) => {
  if (!rawData || rawData.length === 0) return [];
  
  const { emCategory, specialty, showConflicts } = filters;
  
  // Filter raw data
  let filtered = rawData.filter(row => {
    if (emCategory && row.em_category !== emCategory) return false;
    if (specialty && row.note_specialty_designation !== specialty) return false;
    if (!showConflicts && (
      row.flag_category_conflict || 
      row.flag_subcategory_conflict || 
      row.flag_level_conflict
    )) return false;
    return true;
  });
  
  // Group by provider or coder
  const groupKey = groupBy === 'provider' ? 'billing_provider_name' : 'username';
  const aggMap = new Map();
  
  for (const row of filtered) {
    const key = row[groupKey];
    if (!key) continue;
    
    if (!aggMap.has(key)) {
      aggMap.set(key, {
        name: key,
        [groupKey]: key,
        txn_count: 0,
        txn_low: 0,
        txn_med: 0,
        txn_high: 0,
        specialties: new Map(),
        categories: new Map(),
        has_conflicts: false
      });
    }
    
    const agg = aggMap.get(key);
    agg.txn_low += row.case_count_low || 0;
    agg.txn_med += row.case_count_med || 0;
    agg.txn_high += row.case_count_high || 0;
    agg.txn_count = agg.txn_low + agg.txn_med + agg.txn_high;
    
    // Track specialty distribution
    if (row.note_specialty_designation) {
      const spec = row.note_specialty_designation;
      const caseCount = (row.case_count_low || 0) + (row.case_count_med || 0) + (row.case_count_high || 0);
      agg.specialties.set(spec, (agg.specialties.get(spec) || 0) + caseCount);
    }
    
    // Track category distribution
    if (row.em_category) {
      const cat = row.em_category;
      const caseCount = (row.case_count_low || 0) + (row.case_count_med || 0) + (row.case_count_high || 0);
      agg.categories.set(cat, (agg.categories.get(cat) || 0) + caseCount);
    }
    
    if (row.flag_category_conflict || row.flag_subcategory_conflict || row.flag_level_conflict) {
      agg.has_conflicts = true;
    }
  }
  
  // Calculate derived metrics
  const aggregated = Array.from(aggMap.values()).map(d => {
    // Convert Maps to arrays for charts
    const categoryArray = Array.from(d.categories.entries())
      .map(([label, count]) => ({ label, count }))
      .sort((a, b) => b.count - a.count);
    
    const specialtyArray = Array.from(d.specialties.entries())
      .map(([label, count]) => ({ label, count }))
      .sort((a, b) => b.count - a.count);
    
    return {
      ...d,
      avg_severity: d.txn_count > 0 
        ? (d.txn_low * 1 + d.txn_med * 2 + d.txn_high * 3) / d.txn_count 
        : 0,
      high_over_low_ratio: d.txn_low > 0 ? d.txn_high / d.txn_low : 0,
      pct_low: d.txn_count > 0 ? d.txn_low / d.txn_count : 0,
      pct_med: d.txn_count > 0 ? d.txn_med / d.txn_count : 0,
      pct_high: d.txn_count > 0 ? d.txn_high / d.txn_count : 0,
      category_breakdown: categoryArray,
      specialty_breakdown: specialtyArray,
    };
  });
  
  return aggregated;
};

/**
 * Calculate summary statistics from aggregated data
 * 
 * @param {Array} aggregatedData - Aggregated provider/coder data
 * @returns {object} Summary statistics
 */
export const calculateSummaryStats = (aggregatedData) => {
  if (!aggregatedData || aggregatedData.length === 0) {
    return {
      entityCount: 0,
      totalCases: 0,
      avgSeverity: 0,
      avgCaseVolume: 0,
      lowPct: 0,
      medPct: 0,
      highPct: 0,
      totalRvu: 0,
      totalRvuDollars: 0,
      avgRvuPerCase: 0,
    };
  }
  
  const totalCases = aggregatedData.reduce((sum, d) => sum + d.txn_count, 0);
  const totalLow = aggregatedData.reduce((sum, d) => sum + d.txn_low, 0);
  const totalMed = aggregatedData.reduce((sum, d) => sum + d.txn_med, 0);
  const totalHigh = aggregatedData.reduce((sum, d) => sum + d.txn_high, 0);
  const totalRvu = aggregatedData.reduce((sum, d) => sum + (d.total_rvu || 0), 0);
  const totalRvuDollars = aggregatedData.reduce((sum, d) => sum + (d.total_rvu_dollars || 0), 0);
  
  return {
    entityCount: aggregatedData.length,
    totalCases,
    avgSeverity: totalCases > 0 
      ? (totalLow * 1 + totalMed * 2 + totalHigh * 3) / totalCases 
      : 0,
    avgCaseVolume: aggregatedData.length > 0 
      ? Math.round(totalCases / aggregatedData.length)
      : 0,
    lowPct: totalCases > 0 ? (totalLow / totalCases) * 100 : 0,
    medPct: totalCases > 0 ? (totalMed / totalCases) * 100 : 0,
    highPct: totalCases > 0 ? (totalHigh / totalCases) * 100 : 0,
    totalRvu,
    totalRvuDollars,
    avgRvuPerCase: totalCases > 0 ? totalRvu / totalCases : 0,
  };
};

/**
 * Apply min transactions filter to aggregated data
 * 
 * @param {Array} data - Aggregated data
 * @param {number} minTransactions - Minimum transaction threshold
 * @returns {Array} Filtered data
 */
export const filterByMinTransactions = (data, minTransactions = 0) => {
  if (!minTransactions || minTransactions <= 0) return data;
  return data.filter(d => d.txn_count >= minTransactions);
};

/**
 * Get severity color based on average severity value
 * 
 * @param {number} severity - Average severity (1-3)
 * @returns {string} CSS color value
 */
export const getSeverityColor = (severity) => {
  if (severity <= 1.5) return 'var(--bs-success)'; // Green for low
  if (severity <= 2.5) return 'var(--bs-warning)'; // Yellow for medium
  return 'var(--bs-danger)'; // Red for high
};

/**
 * Format provider name for display
 * 
 * @param {string} name - Full name (often "Last, First")
 * @returns {object} { lastName, firstName }
 */
export const formatProviderName = (name) => {
  if (!name) return { lastName: 'Unknown', firstName: '' };
  
  const parts = name.split(',').map(s => s.trim());
  if (parts.length >= 2) {
    return {
      lastName: parts[0],
      firstName: parts.slice(1).join(', '),
    };
  }
  return { lastName: name, firstName: '' };
};

/**
 * Format coder username (remove domain suffix)
 * 
 * @param {string} username - Email or username
 * @returns {string} Cleaned username
 */
export const formatCoderName = (username) => {
  if (!username) return 'Unknown';
  return username.replace(/@.*$/, '');
};

/**
 * Build a lookup map for benchmark data
 * Key: "SPECIALTY|SUBCATEGORY" → { pct_low, pct_med, pct_high, total, rvu_per_case }
 * 
 * @param {Array} benchmarkData - Raw benchmark data from API
 * @returns {Map} Benchmark lookup map
 */
export const buildBenchmarkLookup = (benchmarkData) => {
  if (!benchmarkData || benchmarkData.length === 0) return new Map();
  
  // First, aggregate benchmark counts and RVUs by specialty + subcategory
  const aggMap = new Map();
  
  for (const row of benchmarkData) {
    const key = `${row.cms_specialty}|${row.em_subcategory}`;
    
    if (!aggMap.has(key)) {
      aggMap.set(key, { 
        low: 0, med: 0, high: 0, total: 0,
        total_rvu: 0, total_work_rvu: 0, total_dollars: 0,
        conversion_factor: row.conversion_factor || 33.29
      });
    }
    
    const agg = aggMap.get(key);
    const count = row.benchmark_count || 0;
    
    if (row.em_level === 'low') agg.low += count;
    else if (row.em_level === 'med') agg.med += count;
    else if (row.em_level === 'high') agg.high += count;
    
    agg.total += count;
    agg.total_rvu += row.benchmark_total_rvu || 0;
    agg.total_work_rvu += row.benchmark_work_rvu || 0;
    agg.total_dollars += row.benchmark_total_dollars || 0;
  }
  
  // Convert to percentages and calculate per-case RVU
  const lookupMap = new Map();
  for (const [key, agg] of aggMap) {
    if (agg.total > 0) {
      lookupMap.set(key, {
        pct_low: agg.low / agg.total,
        pct_med: agg.med / agg.total,
        pct_high: agg.high / agg.total,
        total: agg.total,
        rvu_per_case: agg.total_rvu / agg.total,
        work_rvu_per_case: agg.total_work_rvu / agg.total,
        dollars_per_case: agg.total_dollars / agg.total,
        conversion_factor: agg.conversion_factor,
      });
    }
  }
  
  return lookupMap;
};

/**
 * Calculate expected average severity and RVU for a provider based on benchmark
 * Uses the provider's actual specialty + subcategory mix, but applies benchmark distributions
 * 
 * IMPORTANT: Calculates undercoding and overcoding SEPARATELY (not netted out)
 * - For each subcategory, compare actual vs benchmark
 * - If actual < benchmark → undercoding (opportunity)
 * - If actual > benchmark → overcoding (compliance risk)
 * 
 * @param {object} provider - Aggregated provider data (with subcategoryBreakdown)
 * @param {Map} benchmarkLookup - Benchmark lookup from buildBenchmarkLookup
 * @returns {object} Metrics including separate under/over calculations
 */
export const calculateExpectedMetrics = (provider, benchmarkLookup) => {
  if (!provider.subcategory_breakdown || provider.subcategory_breakdown.length === 0) {
    return { 
      expectedSeverity: null, expectedRvu: null, expectedDollars: null,
      undercodedRvu: 0, undercodedDollars: 0, undercodedCases: 0,
      overcodedRvu: 0, overcodedDollars: 0, overcodedCases: 0,
    };
  }
  
  let expectedLow = 0;
  let expectedMed = 0;
  let expectedHigh = 0;
  let expectedRvu = 0;
  let expectedDollars = 0;
  let matchedTotal = 0;
  
  // Separate tracking for under/over coding per subcategory
  let undercodedRvu = 0;
  let undercodedDollars = 0;
  let undercodedCases = 0;  // Cases in subcategories where provider undercodes
  let overcodedRvu = 0;
  let overcodedDollars = 0;
  let overcodedCases = 0;   // Cases in subcategories where provider overcodes
  
  // For each subcategory the provider bills...
  for (const sub of provider.subcategory_breakdown) {
    // Look up benchmark for this specialty + subcategory
    const key = `${sub.specialty}|${sub.subcategory}`;
    const benchmark = benchmarkLookup.get(key);
    
    if (benchmark) {
      // Apply benchmark percentages to this provider's case count for this subcategory
      const subcatExpectedLow = sub.total * benchmark.pct_low;
      const subcatExpectedMed = sub.total * benchmark.pct_med;
      const subcatExpectedHigh = sub.total * benchmark.pct_high;
      
      expectedLow += subcatExpectedLow;
      expectedMed += subcatExpectedMed;
      expectedHigh += subcatExpectedHigh;
      
      // Expected RVU for this subcategory
      const subcatExpectedRvu = sub.total * (benchmark.rvu_per_case || 0);
      const subcatExpectedDollars = sub.total * (benchmark.dollars_per_case || 0);
      expectedRvu += subcatExpectedRvu;
      expectedDollars += subcatExpectedDollars;
      matchedTotal += sub.total;
      
      // Compare actual to expected for this specific subcategory
      const actualRvu = sub.rvu || 0;
      const actualDollars = sub.rvu_dollars || 0;
      const rvuDiff = actualRvu - subcatExpectedRvu;
      const dollarsDiff = actualDollars - subcatExpectedDollars;
      
      // Calculate severity difference for this subcategory
      const actualSeverity = sub.total > 0 
        ? (sub.low * 1 + sub.med * 2 + sub.high * 3) / sub.total 
        : 0;
      const subcatExpectedSeverity = sub.total > 0 
        ? (subcatExpectedLow * 1 + subcatExpectedMed * 2 + subcatExpectedHigh * 3) / sub.total 
        : 0;
      const severityDiff = actualSeverity - subcatExpectedSeverity;
      
      // Categorize as undercoding or overcoding based on severity
      // Negative severity diff = undercoding (billing lower than benchmark)
      // Positive severity diff = overcoding (billing higher than benchmark)
      // STORE these values in the subcategory object for later aggregation
      sub.undercoded_rvu = 0;
      sub.undercoded_dollars = 0;
      sub.overcoded_rvu = 0;
      sub.overcoded_dollars = 0;
      
      if (severityDiff < -0.05) {  // Threshold to filter noise
        const absRvuDiff = Math.abs(rvuDiff);
        const absDollarsDiff = Math.abs(dollarsDiff);
        undercodedRvu += absRvuDiff;
        undercodedDollars += absDollarsDiff;
        undercodedCases += sub.total;
        // Store in subcategory object
        sub.undercoded_rvu = absRvuDiff;
        sub.undercoded_dollars = absDollarsDiff;
      } else if (severityDiff > 0.05) {
        const absRvuDiff = Math.abs(rvuDiff);
        const absDollarsDiff = Math.abs(dollarsDiff);
        overcodedRvu += absRvuDiff;
        overcodedDollars += absDollarsDiff;
        overcodedCases += sub.total;
        // Store in subcategory object
        sub.overcoded_rvu = absRvuDiff;
        sub.overcoded_dollars = absDollarsDiff;
      }
    }
  }
  
  if (matchedTotal === 0) {
    return { 
      expectedSeverity: null, expectedRvu: null, expectedDollars: null,
      undercodedRvu: 0, undercodedDollars: 0, undercodedCases: 0,
      overcodedRvu: 0, overcodedDollars: 0, overcodedCases: 0,
    };
  }
  
  // Calculate weighted average severity (low=1, med=2, high=3)
  const expectedTotal = expectedLow + expectedMed + expectedHigh;
  const expectedSeverity = expectedTotal > 0 
    ? (expectedLow * 1 + expectedMed * 2 + expectedHigh * 3) / expectedTotal 
    : null;
  
  return { 
    expectedSeverity, 
    expectedRvu, 
    expectedDollars,
    undercodedRvu,
    undercodedDollars,
    undercodedCases,
    overcodedRvu,
    overcodedDollars,
    overcodedCases,
  };
};

/**
 * @deprecated Use calculateExpectedMetrics instead
 */
export const calculateExpectedAverage = (provider, benchmarkLookup) => {
  const { expectedSeverity } = calculateExpectedMetrics(provider, benchmarkLookup);
  return expectedSeverity;
};

/**
 * Enhanced aggregation that also tracks subcategory breakdown with specialty and RVUs
 * Required for benchmark comparison calculations
 * 
 * @param {Array} rawData - Raw data from API
 * @param {string} groupBy - 'provider' or 'coder'
 * @param {object} filters - Filter options
 * @param {Map} benchmarkLookup - Optional benchmark lookup for expected avg calculation
 * @returns {Array} Aggregated data with expected averages and RVU metrics
 */
export const aggregateEMDataWithBenchmark = (rawData, groupBy = 'provider', filters = {}, benchmarkLookup = null) => {
  if (!rawData || rawData.length === 0) return [];
  
  const { emCategory, subcategory, specialty, showConflicts } = filters;
  
  // Filter raw data
  let filtered = rawData.filter(row => {
    if (emCategory && row.em_category !== emCategory) return false;
    if (subcategory && row.em_subcategory !== subcategory) return false;
    if (specialty && row.note_specialty_designation !== specialty) return false;
    if (!showConflicts && (
      row.flag_category_conflict || 
      row.flag_subcategory_conflict || 
      row.flag_level_conflict
    )) return false;
    return true;
  });
  
  // Group by provider or coder
  const groupKey = groupBy === 'provider' ? 'billing_provider_name' : 'username';
  const aggMap = new Map();
  
  for (const row of filtered) {
    const key = row[groupKey];
    if (!key) continue;
    
    if (!aggMap.has(key)) {
      aggMap.set(key, {
        name: key,
        [groupKey]: key,
        txn_count: 0,
        txn_low: 0,
        txn_med: 0,
        txn_high: 0,
        // RVU totals
        total_work_rvu: 0,
        total_pe_rvu: 0,
        total_mp_rvu: 0,
        total_rvu: 0,
        total_rvu_dollars: 0,
        conversion_factor: null,
        specialties: new Map(),
        categories: new Map(),
        subcategory_detail: new Map(), // Key: "specialty|subcategory" → {low, med, high, total, rvu}
        has_conflicts: false
      });
    }
    
    const agg = aggMap.get(key);
    const low = row.case_count_low || 0;
    const med = row.case_count_med || 0;
    const high = row.case_count_high || 0;
    
    agg.txn_low += low;
    agg.txn_med += med;
    agg.txn_high += high;
    agg.txn_count = agg.txn_low + agg.txn_med + agg.txn_high;
    
    // Aggregate RVUs (from MGB data that has RVU fields)
    agg.total_work_rvu += row.total_work_rvu || 0;
    agg.total_pe_rvu += row.total_pe_rvu || 0;
    agg.total_mp_rvu += row.total_mp_rvu || 0;
    agg.total_rvu += row.total_rvu || 0;
    agg.total_rvu_dollars += row.total_rvu_dollars || 0;
    if (row.conversion_factor && !agg.conversion_factor) {
      agg.conversion_factor = row.conversion_factor;
    }
    
    // Track specialty distribution
    if (row.note_specialty_designation) {
      const spec = row.note_specialty_designation;
      const caseCount = low + med + high;
      agg.specialties.set(spec, (agg.specialties.get(spec) || 0) + caseCount);
    }
    
    // Track category distribution
    if (row.em_category) {
      const cat = row.em_category;
      const caseCount = low + med + high;
      agg.categories.set(cat, (agg.categories.get(cat) || 0) + caseCount);
    }
    
    // Track subcategory detail (needed for benchmark calculation)
    if (row.note_specialty_designation && row.em_subcategory) {
      const subKey = `${row.note_specialty_designation}|${row.em_subcategory}`;
      if (!agg.subcategory_detail.has(subKey)) {
        agg.subcategory_detail.set(subKey, { 
          specialty: row.note_specialty_designation,
          subcategory: row.em_subcategory,
          low: 0, med: 0, high: 0, total: 0,
          rvu: 0, rvu_dollars: 0
        });
      }
      const detail = agg.subcategory_detail.get(subKey);
      detail.low += low;
      detail.med += med;
      detail.high += high;
      detail.total += low + med + high;
      detail.rvu += row.total_rvu || 0;
      detail.rvu_dollars += row.total_rvu_dollars || 0;
    }
    
    if (row.flag_category_conflict || row.flag_subcategory_conflict || row.flag_level_conflict) {
      agg.has_conflicts = true;
    }
  }
  
  // Calculate derived metrics
  const aggregated = Array.from(aggMap.values()).map(d => {
    // Convert Maps to arrays for charts
    const categoryArray = Array.from(d.categories.entries())
      .map(([label, count]) => ({ label, count }))
      .sort((a, b) => b.count - a.count);
    
    const specialtyArray = Array.from(d.specialties.entries())
      .map(([label, count]) => ({ label, count }))
      .sort((a, b) => b.count - a.count);
    
    const subcategoryArray = Array.from(d.subcategory_detail.values())
      .sort((a, b) => b.total - a.total);
    
    const avgSeverity = d.txn_count > 0 
      ? (d.txn_low * 1 + d.txn_med * 2 + d.txn_high * 3) / d.txn_count 
      : 0;
    
    const rvuPerCase = d.txn_count > 0 ? d.total_rvu / d.txn_count : 0;
    
    const result = {
      ...d,
      avg_severity: avgSeverity,
      high_over_low_ratio: d.txn_low > 0 ? d.txn_high / d.txn_low : 0,
      pct_low: d.txn_count > 0 ? d.txn_low / d.txn_count : 0,
      pct_med: d.txn_count > 0 ? d.txn_med / d.txn_count : 0,
      pct_high: d.txn_count > 0 ? d.txn_high / d.txn_count : 0,
      rvu_per_case: rvuPerCase,
      category_breakdown: categoryArray,
      specialty_breakdown: specialtyArray,
      subcategory_breakdown: subcategoryArray,
    };
    
    // Calculate expected metrics if benchmark lookup provided
    if (benchmarkLookup && benchmarkLookup.size > 0) {
      const expected = calculateExpectedMetrics(result, benchmarkLookup);
      result.expected_avg_severity = expected.expectedSeverity;
      result.expected_rvu = expected.expectedRvu;
      result.expected_rvu_dollars = expected.expectedDollars;
      
      // Net deltas (for backward compatibility and overall direction)
      result.severity_delta = expected.expectedSeverity != null 
        ? avgSeverity - expected.expectedSeverity 
        : null;
      result.rvu_delta = expected.expectedRvu != null 
        ? d.total_rvu - expected.expectedRvu 
        : null;
      result.rvu_dollars_delta = expected.expectedDollars != null 
        ? d.total_rvu_dollars - expected.expectedDollars 
        : null;
      
      // Separate under/over coding metrics (DO NOT net out)
      result.undercoded_rvu = expected.undercodedRvu;
      result.undercoded_dollars = expected.undercodedDollars;
      result.undercoded_cases = expected.undercodedCases;
      result.undercoded_pct = d.txn_count > 0 
        ? (expected.undercodedCases / d.txn_count) * 100 
        : 0;
      
      result.overcoded_rvu = expected.overcodedRvu;
      result.overcoded_dollars = expected.overcodedDollars;
      result.overcoded_cases = expected.overcodedCases;
      result.overcoded_pct = d.txn_count > 0 
        ? (expected.overcodedCases / d.txn_count) * 100 
        : 0;
    }
    
    return result;
  });
  
  return aggregated;
};

/**
 * Aggregate E/M data by specialty with benchmark comparison
 * 
 * IMPORTANT: This computes under/over coding by first aggregating by provider,
 * then grouping by specialty and SUMMING provider-level under/over amounts.
 * This ensures the numbers match when you drill down to the Provider Breakdown.
 * 
 * @param {Array} rawData - Raw data from API
 * @param {object} filters - Filter options (emCategory, showConflicts)
 * @param {Map} benchmarkLookup - Benchmark lookup from buildBenchmarkLookup
 * @returns {Array} Aggregated data by specialty
 */
export const aggregateEMDataBySpecialty = (rawData, filters = {}, benchmarkLookup = null) => {
  if (!rawData || rawData.length === 0) return [];
  
  const { emCategory, showConflicts } = filters;
  
  // Filter raw data (don't filter by specialty since we're aggregating by it)
  let filtered = rawData.filter(row => {
    if (emCategory && row.em_category !== emCategory) return false;
    if (!showConflicts && (
      row.flag_category_conflict || 
      row.flag_subcategory_conflict || 
      row.flag_level_conflict
    )) return false;
    return true;
  });
  
  // Get unique specialties first
  const specialties = [...new Set(filtered.map(r => r.note_specialty_designation).filter(Boolean))];
  
  // For each specialty, aggregate by provider within that specialty, then sum
  const results = [];
  
  for (const specialty of specialties) {
    // Filter to just this specialty's data
    const specialtyRows = filtered.filter(r => r.note_specialty_designation === specialty);
    
    // Aggregate by provider within this specialty
    const providerData = aggregateEMDataWithBenchmark(
      specialtyRows, 
      'provider', 
      { showConflicts: true }, // Already filtered, don't double-filter
      benchmarkLookup
    );
    
    // Now aggregate the specialty totals by summing provider metrics
    let txn_count = 0, txn_low = 0, txn_med = 0, txn_high = 0;
    let total_rvu = 0, total_rvu_dollars = 0;
    let undercoded_dollars = 0, undercoded_cases = 0, undercoded_rvu = 0;
    let overcoded_dollars = 0, overcoded_cases = 0, overcoded_rvu = 0;
    const providers = new Set();
    const coders = new Set();
    const categories = new Map();
    const subcategoryMap = new Map();
    
    for (const provider of providerData) {
      txn_count += provider.txn_count || 0;
      txn_low += provider.txn_low || 0;
      txn_med += provider.txn_med || 0;
      txn_high += provider.txn_high || 0;
      total_rvu += provider.total_rvu || 0;
      total_rvu_dollars += provider.total_rvu_dollars || 0;
      
      // Sum under/over coding from provider level - this is the key fix!
      undercoded_dollars += provider.undercoded_dollars || 0;
      undercoded_cases += provider.undercoded_cases || 0;
      undercoded_rvu += provider.undercoded_rvu || 0;
      overcoded_dollars += provider.overcoded_dollars || 0;
      overcoded_cases += provider.overcoded_cases || 0;
      overcoded_rvu += provider.overcoded_rvu || 0;
      
      providers.add(provider.name);
      
      // Aggregate categories
      if (provider.category_breakdown) {
        for (const cat of provider.category_breakdown) {
          categories.set(cat.label, (categories.get(cat.label) || 0) + cat.count);
        }
      }
      
      // Aggregate subcategories
      if (provider.subcategory_breakdown) {
        for (const sub of provider.subcategory_breakdown) {
          const key = sub.subcategory;
          if (!subcategoryMap.has(key)) {
            subcategoryMap.set(key, {
              specialty: specialty,
              subcategory: sub.subcategory,
              low: 0, med: 0, high: 0, total: 0,
              rvu: 0, rvu_dollars: 0,
              undercoded_rvu: 0, undercoded_dollars: 0,
              overcoded_rvu: 0, overcoded_dollars: 0,
            });
          }
          const existing = subcategoryMap.get(key);
          existing.low += sub.low || 0;
          existing.med += sub.med || 0;
          existing.high += sub.high || 0;
          existing.total += sub.total || 0;
          existing.rvu += sub.rvu || 0;
          existing.rvu_dollars += sub.rvu_dollars || 0;
          // Sum provider-level under/over per subcategory
          existing.undercoded_rvu += sub.undercoded_rvu || 0;
          existing.undercoded_dollars += sub.undercoded_dollars || 0;
          existing.overcoded_rvu += sub.overcoded_rvu || 0;
          existing.overcoded_dollars += sub.overcoded_dollars || 0;
        }
      }
    }
    
    // Also count coders from raw data
    specialtyRows.forEach(row => {
      if (row.username) coders.add(row.username);
    });
    
    const categoryArray = Array.from(categories.entries())
      .map(([label, count]) => ({ label, count }))
      .sort((a, b) => b.count - a.count);
    
    const subcategoryArray = Array.from(subcategoryMap.values())
      .sort((a, b) => b.total - a.total);
    
    const avgSeverity = txn_count > 0 
      ? (txn_low * 1 + txn_med * 2 + txn_high * 3) / txn_count 
      : 0;
    
    results.push({
      name: specialty,
      specialty: specialty,
      txn_count,
      txn_low,
      txn_med,
      txn_high,
      total_rvu,
      total_rvu_dollars,
      avg_severity: avgSeverity,
      pct_low: txn_count > 0 ? txn_low / txn_count : 0,
      pct_med: txn_count > 0 ? txn_med / txn_count : 0,
      pct_high: txn_count > 0 ? txn_high / txn_count : 0,
      rvu_per_case: txn_count > 0 ? total_rvu / txn_count : 0,
      provider_count: providers.size,
      coder_count: coders.size,
      category_breakdown: categoryArray,
      subcategory_breakdown: subcategoryArray,
      // Under/over coding metrics - sum of provider-level (ensures consistency!)
      undercoded_dollars,
      undercoded_cases,
      undercoded_rvu,
      undercoded_pct: txn_count > 0 ? (undercoded_cases / txn_count) * 100 : 0,
      overcoded_dollars,
      overcoded_cases,
      overcoded_rvu,
      overcoded_pct: txn_count > 0 ? (overcoded_cases / txn_count) * 100 : 0,
    });
  }
  
  return results;
};

