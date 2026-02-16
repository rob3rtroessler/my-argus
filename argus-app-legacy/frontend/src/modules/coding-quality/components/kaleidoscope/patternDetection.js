/**
 * Pattern Detection Algorithms for Kaleidoscope
 * 
 * Analyzes case data to identify outliers, anomalies, and insights.
 * Each pattern includes a suggested configuration that optimally highlights it.
 */

import { generateConfigId } from './configurationUtils';

/**
 * Safely get a nested value from an object using a dot-separated path
 */
const getValue = (obj, path) => {
    if (!path) return undefined;
    return path.split('.').reduce((acc, key) => acc?.[key], obj);
};

/**
 * Calculate mean and standard deviation for an array of numbers
 */
const calcStats = (values) => {
    if (!values || values.length === 0) return { mean: 0, std: 0 };
    const mean = values.reduce((a, b) => a + b, 0) / values.length;
    const variance = values.reduce((acc, val) => acc + Math.pow(val - mean, 2), 0) / values.length;
    return { mean, std: Math.sqrt(variance) };
};

/**
 * Extract all codes of a given type from cases
 */
const groupCasesByCode = (cases, codeType) => {
    const groups = {};
    
    cases.forEach(c => {
        const codeData = c[`mapped_${codeType}_v1`];
        if (!codeData?.codes) return;
        
        codeData.codes.forEach((code, idx) => {
            if (!groups[code]) groups[code] = [];
            groups[code].push({
                caseId: c.case_id,
                assessment: codeData.assessments?.[idx] || 'UNKNOWN'
            });
        });
    });
    
    return groups;
};

/**
 * Base tile layouts for pattern configurations
 */
const BASE_LAYOUTS = {
    // Focused view: Large explorer, focused slicer, case list
    focused: {
        summary: { lg: { x: 0, y: 0, w: 4, h: 8 }, md: { x: 0, y: 0, w: 10, h: 10 } },
        explorer: { lg: { x: 4, y: 0, w: 6, h: 12 }, md: { x: 0, y: 10, w: 10, h: 14 } },
        kaleidoscope: { lg: { x: 10, y: 0, w: 2, h: 8 }, md: { x: 0, y: 24, w: 3, h: 10 } },
        slicer_primary: { lg: { x: 0, y: 8, w: 4, h: 10 }, md: { x: 3, y: 24, w: 7, h: 10 } },
        case_list: { lg: { x: 4, y: 12, w: 8, h: 6 }, md: { x: 0, y: 34, w: 10, h: 10 } }
    },
    // Comparison view: Two slicers side by side
    comparison: {
        summary: { lg: { x: 0, y: 0, w: 4, h: 8 }, md: { x: 0, y: 0, w: 10, h: 10 } },
        explorer: { lg: { x: 4, y: 0, w: 6, h: 10 }, md: { x: 0, y: 10, w: 10, h: 12 } },
        kaleidoscope: { lg: { x: 10, y: 0, w: 2, h: 8 }, md: { x: 0, y: 22, w: 3, h: 10 } },
        slicer_cpt: { lg: { x: 0, y: 8, w: 5, h: 8 }, md: { x: 3, y: 22, w: 4, h: 10 } },
        slicer_icd: { lg: { x: 5, y: 8, w: 5, h: 8 }, md: { x: 7, y: 22, w: 3, h: 10 } },
        case_list: { lg: { x: 0, y: 16, w: 12, h: 6 }, md: { x: 0, y: 32, w: 10, h: 10 } }
    }
};

/**
 * Generate a configuration optimized for a specific code pattern
 */
const generateCodePatternConfig = (pattern, codeType, code) => {
    const isCPT = codeType === 'cpt';
    const scoreField = isCPT ? 'cpt_new_score' : 'icd_new_score';
    const categoryField = isCPT ? 'cpt_final_category' : 'icd_final_category';
    const fnField = isCPT ? 'metrics.detail.cpt.fn' : 'metrics.detail.icd.fn';
    
    return {
        id: generateConfigId(),
        name: `Investigate: ${codeType.toUpperCase()} ${code}`,
        question: `Why does ${codeType.toUpperCase()} ${code} have high errors?`,
        description: pattern.description,
        version: 1,
        isDefault: false,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
        
        global: { ruleId: null },
        
        tiles: [
            {
                id: 'summary_01',
                type: 'summary',
                title: 'Summary',
                layout: BASE_LAYOUTS.focused.summary,
                settings: { scoreField: scoreField },
                filters: [],
                selection: null
            },
            {
                id: 'explorer_01',
                type: 'explorer',
                title: `${codeType.toUpperCase()} ${code} Cases`,
                layout: BASE_LAYOUTS.focused.explorer,
                settings: {
                    xField: categoryField,
                    yField: fnField,
                    colorField: 'overall_final_category',
                    sizeField: 'count',
                    aggregation: { enabled: false }  // Show individual cases
                },
                filters: [],
                selection: null
            },
            {
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: BASE_LAYOUTS.focused.kaleidoscope,
                settings: {},
                filters: [],
                selection: null
            },
            {
                id: `slicer_${codeType}`,
                type: 'slicer',
                title: `${codeType.toUpperCase()} Codes`,
                layout: BASE_LAYOUTS.focused.slicer_primary,
                settings: {
                    labelType: codeType,
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [
                    { field: `mapped_${codeType}_v1.codes`, operator: 'contains', value: code }
                ],
                selection: null
            },
            {
                id: 'case_list_01',
                type: 'case_list',
                title: `Cases with ${codeType.toUpperCase()} ${code}`,
                layout: BASE_LAYOUTS.focused.case_list,
                settings: {
                    sortColumn: scoreField,
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],
        
        connections: {
            'explorer_01': ['summary_01'],
            [`slicer_${codeType}`]: ['explorer_01'],
            'case_list_01': [`slicer_${codeType}`]
        }
    };
};

/**
 * Pattern: High Error Rate CPTs/ICDs
 */
const detectHighErrorRateCodes = (cases, codeType = 'cpt', threshold = 0.3, minCount = 3) => {
    const groups = groupCasesByCode(cases, codeType);
    const patterns = [];
    
    Object.entries(groups).forEach(([code, occurrences]) => {
        if (occurrences.length < minCount) return;
        
        const errors = occurrences.filter(o => 
            o.assessment.includes('FN') || o.assessment.includes('FP')
        );
        const errorRate = errors.length / occurrences.length;
        
        if (errorRate >= threshold) {
            const fnCount = errors.filter(o => o.assessment.includes('FN')).length;
            const fpCount = errors.filter(o => o.assessment.includes('FP')).length;
            
            const pattern = {
                id: `high-error-${codeType}-${code}`,
                type: 'high_error_rate',
                severity: errorRate > 0.5 ? 'high' : 'medium',
                title: `${codeType.toUpperCase()} ${code} — ${Math.round(errorRate * 100)}% error rate`,
                description: `${occurrences.length} cases with this code have errors (${fnCount} FN, ${fpCount} FP). This code may need more training data or threshold adjustment.`,
                stats: {
                    caseCount: occurrences.length,
                    errorRate,
                    fnCount,
                    fpCount,
                    code,
                    codeType
                },
                filterToApply: {
                    field: `mapped_${codeType}_v1.codes`,
                    operator: 'contains',
                    value: code
                },
                matchingCaseIds: occurrences.map(o => o.caseId)
            };
            
            // Add suggested configuration
            pattern.suggestedConfiguration = generateCodePatternConfig(pattern, codeType, code);
            
            patterns.push(pattern);
        }
    });
    
    return patterns.sort((a, b) => b.stats.errorRate - a.stats.errorRate);
};

/**
 * Generate configuration for "Never Predicted" shards
 * 
 * Layout (based on user's ICD shard template):
 *   Row 1: [Summary w=4] [Explorer w=3] [CPT Overview w=3] [Kaleidoscope w=2]
 *   Row 2: [ICD Codes w=4 (with SELECTION)] [ICD Drill Through w=4] [Case List w=4]
 * 
 * The key is that the first code slicer has a SELECTION on the problematic code,
 * which cascades to downstream tiles via connections.
 */
const generateNeverPredictedConfig = (pattern, codeType, code) => {
    const isCPT = codeType === 'cpt';
    const scoreField = isCPT ? 'cpt_new_score' : 'icd_new_score';
    const otherType = isCPT ? 'icd' : 'cpt';
    
    // Build selection for the problematic code
    // Format: "yKey|stackKey" for each assessment type (we select ALL stacks for this code)
    // Common assessments for FN: "Added: MISSED CPT", "Added: NON PRIMARY", etc.
    const codeSelection = {
        stacks: [
            `${code}|Added: MISSED ${codeType.toUpperCase()}`,
            `${code}|Added: NON PRIMARY`,
            `${code}|FN`,
            `${code}|IDEAL`  // Include IDEAL in case there are any
        ]
    };
    
    return {
        id: generateConfigId(),
        name: `Investigate: ${codeType.toUpperCase()} ${code}`,
        description: pattern.description,
        tileFlow: ['Summary', 'Explorer', `${otherType.toUpperCase()} Overview`, `${codeType.toUpperCase()} Codes`, `${codeType.toUpperCase()} Drill Through`, 'Case List'],
        version: 1,
        isDefault: false,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
        
        global: { ruleId: null },
        
        tiles: [
            // Row 1: Summary + Explorer + Other Type Overview + Kaleidoscope
            {
                id: 'summary_01',
                type: 'summary',
                title: 'Summary',
                layout: {
                    lg: { x: 0, y: 0, w: 4, h: 10 },
                    md: { x: 0, y: 0, w: 10, h: 10 }
                },
                settings: { scoreField: 'total_new_score' },
                filters: [],
                selection: null
            },
            {
                id: 'explorer_01',
                type: 'explorer',
                title: 'Explorer',
                layout: {
                    lg: { x: 4, y: 0, w: 3, h: 10 },
                    md: { x: 0, y: 10, w: 7, h: 12 }
                },
                settings: {
                    xField: 'overall_final_category',
                    yField: 'total_new_score',
                    colorField: 'overall_final_category',
                    sizeField: 'count',
                    aggregation: { enabled: true }
                },
                filters: [],
                selection: null
            },
            {
                id: `slicer_${otherType}_overview`,
                type: 'slicer',
                title: `${otherType.toUpperCase()} Overview`,
                layout: {
                    lg: { x: 7, y: 0, w: 3, h: 10 },
                    md: { x: 0, y: 22, w: 5, h: 10 }
                },
                settings: {
                    labelType: otherType,
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                selection: null
            },
            {
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: {
                    lg: { x: 10, y: 0, w: 2, h: 10 },
                    md: { x: 7, y: 10, w: 3, h: 12 }
                },
                settings: {},
                filters: [],
                selection: null
            },
            // Row 2: Code Slicer (with SELECTION) + Drill Through + Case List
            {
                // This slicer shows ALL codes but has SELECTION on the problematic one
                id: `slicer_${codeType}`,
                type: 'slicer',
                title: `${codeType.toUpperCase()} Codes`,
                layout: {
                    lg: { x: 0, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 22, w: 4, h: 10 }
                },
                settings: {
                    labelType: codeType,
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                // KEY: Pre-select the problematic code so downstream tiles filter to it
                selection: codeSelection
            },
            {
                // Drill-through shows detailed view of selected code
                id: `slicer_${codeType}_drill`,
                type: 'slicer',
                title: `${codeType.toUpperCase()} Drill Through`,
                layout: {
                    lg: { x: 4, y: 10, w: 4, h: 9 },
                    md: { x: 4, y: 22, w: 3, h: 10 }
                },
                settings: {
                    labelType: codeType,
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                selection: null  // Receives filtered data from upstream slicer's selection
            },
            // Case List (connected to all)
            {
                id: 'case_list_01',
                type: 'case_list',
                title: `Cases with ${codeType.toUpperCase()} ${code}`,
                layout: {
                    lg: { x: 8, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 32, w: 10, h: 10 }
                },
                settings: {
                    sortColumn: scoreField,
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],
        
        // Cascading connections: each downstream tile subscribes to ALL upstream
        connections: {
            'summary_01': [],
            'explorer_01': ['summary_01'],
            [`slicer_${otherType}_overview`]: ['summary_01', 'explorer_01'],
            'kaleidoscope_01': [],
            [`slicer_${codeType}`]: ['summary_01', 'explorer_01', `slicer_${otherType}_overview`],
            [`slicer_${codeType}_drill`]: ['summary_01', 'explorer_01', `slicer_${otherType}_overview`, `slicer_${codeType}`],
            'case_list_01': ['summary_01', 'explorer_01', `slicer_${otherType}_overview`, `slicer_${codeType}`, `slicer_${codeType}_drill`]
        }
    };
};

/**
 * Shard: Never Predicted Codes (100% FN)
 */
const detectNeverPredictedCodes = (cases, codeType = 'cpt', minCount = 2) => {
    const groups = groupCasesByCode(cases, codeType);
    const patterns = [];
    
    Object.entries(groups).forEach(([code, occurrences]) => {
        if (occurrences.length < minCount) return;
        
        const allFN = occurrences.every(o => o.assessment.includes('FN') || o.assessment.includes('Added'));
        
        if (allFN) {
            const pattern = {
                id: `never-predicted-${codeType}-${code}`,
                type: 'never_predicted',
                severity: 'high',
                title: `${codeType.toUpperCase()} ${code} — never predicted`,
                description: `All ${occurrences.length} occurrences are false negatives. The model never predicts this code — it likely needs more training examples.`,
                stats: {
                    caseCount: occurrences.length,
                    missRate: 1.0,
                    code,
                    codeType
                },
                filterToApply: {
                    field: `mapped_${codeType}_v1.codes`,
                    operator: 'contains',
                    value: code
                },
                matchingCaseIds: [...new Set(occurrences.map(o => o.caseId))]
            };
            
            // Add suggested configuration with specialized layout
            pattern.suggestedConfiguration = generateNeverPredictedConfig(pattern, codeType, code);
            
            patterns.push(pattern);
        }
    });
    
    return patterns.sort((a, b) => b.stats.caseCount - a.stats.caseCount);
};

/**
 * Pattern: Score Outliers
 */
const detectScoreOutliers = (cases, sigmaThreshold = 2) => {
    const scores = cases.map(c => c.total_new_score || 0);
    const { mean, std } = calcStats(scores);
    
    const lowerBound = mean - (sigmaThreshold * std);
    const outliers = cases.filter(c => (c.total_new_score || 0) < lowerBound);
    
    if (outliers.length === 0 || outliers.length === cases.length) return [];
    
    const pattern = {
        id: 'score-outliers',
        type: 'score_outlier',
        severity: 'medium',
        title: `${outliers.length} score outliers`,
        description: `Cases with total score below ${lowerBound.toFixed(1)} (${sigmaThreshold}σ below mean of ${mean.toFixed(1)}). These are unusually problematic cases.`,
        stats: {
            caseCount: outliers.length,
            threshold: lowerBound,
            mean,
            std
        },
        filterToApply: {
            field: 'total_new_score',
            operator: 'less_than',
            value: lowerBound
        },
        matchingCaseIds: outliers.map(c => c.case_id)
    };
    
    // Suggested configuration for score outliers
    pattern.suggestedConfiguration = {
        id: generateConfigId(),
        name: 'Investigate: Score Outliers',
        question: 'Why do these cases have unusually low scores?',
        description: pattern.description,
        version: 1,
        isDefault: false,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
        
        global: { ruleId: null },
        
        tiles: [
            {
                id: 'summary_01',
                type: 'summary',
                title: 'Summary (Score Focus)',
                layout: BASE_LAYOUTS.comparison.summary,
                settings: { scoreField: 'total_new_score' },
                filters: [],
                selection: { type: 'range', value: { min: 0, max: lowerBound, field: 'total_new_score' } }
            },
            {
                id: 'explorer_01',
                type: 'explorer',
                title: 'Score Outliers',
                layout: BASE_LAYOUTS.comparison.explorer,
                settings: {
                    xField: 'overall_final_category',
                    yField: 'total_new_score',
                    colorField: 'overall_final_category',
                    sizeField: 'metrics.fn',
                    aggregation: { enabled: false }
                },
                filters: [],
                selection: null
            },
            {
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: BASE_LAYOUTS.comparison.kaleidoscope,
                settings: {},
                filters: [],
                selection: null
            },
            {
                id: 'slicer_cpt',
                type: 'slicer',
                title: 'CPT Breakdown',
                layout: BASE_LAYOUTS.comparison.slicer_cpt,
                settings: {
                    labelType: 'cpt',
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                selection: null
            },
            {
                id: 'slicer_icd',
                type: 'slicer',
                title: 'ICD Breakdown',
                layout: BASE_LAYOUTS.comparison.slicer_icd,
                settings: {
                    labelType: 'icd',
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                selection: null
            },
            {
                id: 'case_list_01',
                type: 'case_list',
                title: 'Outlier Cases',
                layout: BASE_LAYOUTS.comparison.case_list,
                settings: {
                    sortColumn: 'total_new_score',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [
                    { field: 'total_new_score', operator: 'less_than', value: lowerBound }
                ],
                selection: null
            }
        ],
        
        connections: {
            'explorer_01': ['summary_01'],
            'slicer_cpt': ['explorer_01'],
            'slicer_icd': ['explorer_01'],
            'case_list_01': ['slicer_cpt', 'slicer_icd']
        }
    };
    
    return [pattern];
};

/**
 * Pattern: Low Recall Cases
 */
const detectLowRecallCases = (cases, threshold = 0.4) => {
    const lowRecall = cases.filter(c => {
        const recall = getValue(c, 'metrics.recall');
        return recall !== undefined && recall < threshold;
    });
    
    if (lowRecall.length === 0) return [];
    
    const avgRecall = lowRecall.reduce((acc, c) => acc + (getValue(c, 'metrics.recall') || 0), 0) / lowRecall.length;
    
    const pattern = {
        id: 'low-recall-cluster',
        type: 'low_recall',
        severity: lowRecall.length > 10 ? 'high' : 'medium',
        title: `${lowRecall.length} low recall cases`,
        description: `Cases with recall < ${Math.round(threshold * 100)}% (avg: ${Math.round(avgRecall * 100)}%). We're missing more than half the codes in these cases.`,
        stats: {
            caseCount: lowRecall.length,
            avgRecall,
            threshold
        },
        filterToApply: {
            field: 'metrics.recall',
            operator: 'less_than',
            value: threshold
        },
        matchingCaseIds: lowRecall.map(c => c.case_id)
    };
    
    // Suggested configuration for low recall
    pattern.suggestedConfiguration = {
        id: generateConfigId(),
        name: 'Investigate: Low Recall Cases',
        question: 'Why are we missing so many codes in these cases?',
        description: pattern.description,
        version: 1,
        isDefault: false,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),
        
        global: { ruleId: null },
        
        tiles: [
            {
                id: 'summary_01',
                type: 'summary',
                title: 'Summary',
                layout: { lg: { x: 0, y: 0, w: 4, h: 10 }, md: { x: 0, y: 0, w: 10, h: 12 } },
                settings: { scoreField: 'total_new_score' },
                filters: [],
                selection: null
            },
            {
                id: 'explorer_01',
                type: 'explorer',
                title: 'Recall Analysis',
                layout: { lg: { x: 4, y: 0, w: 6, h: 10 }, md: { x: 0, y: 12, w: 10, h: 14 } },
                settings: {
                    xField: 'metrics.recall',
                    yField: 'total_new_score',
                    colorField: 'overall_final_category',
                    sizeField: 'metrics.fn',
                    aggregation: { enabled: false }
                },
                filters: [],
                selection: null
            },
            {
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: { lg: { x: 10, y: 0, w: 2, h: 10 }, md: { x: 0, y: 26, w: 3, h: 10 } },
                settings: {},
                filters: [],
                selection: null
            },
            {
                id: 'slicer_cpt',
                type: 'slicer',
                title: 'Missed CPTs',
                layout: { lg: { x: 0, y: 10, w: 4, h: 8 }, md: { x: 3, y: 26, w: 4, h: 10 } },
                settings: {
                    labelType: 'cpt',
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [
                    { field: 'assessment_semantic_category', operator: 'contains', value: 'FN' }
                ],
                selection: null
            },
            {
                id: 'slicer_icd',
                type: 'slicer',
                title: 'Missed ICDs',
                layout: { lg: { x: 4, y: 10, w: 4, h: 8 }, md: { x: 7, y: 26, w: 3, h: 10 } },
                settings: {
                    labelType: 'icd',
                    yAxis: 'code',
                    stackBy: 'assessment',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [
                    { field: 'assessment_semantic_category', operator: 'contains', value: 'FN' }
                ],
                selection: null
            },
            {
                id: 'case_list_01',
                type: 'case_list',
                title: 'Low Recall Cases',
                layout: { lg: { x: 8, y: 10, w: 4, h: 8 }, md: { x: 0, y: 36, w: 10, h: 10 } },
                settings: {
                    sortColumn: 'metrics.recall',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [
                    { field: 'metrics.recall', operator: 'less_than', value: threshold }
                ],
                selection: null
            }
        ],
        
        connections: {
            'explorer_01': ['summary_01'],
            'slicer_cpt': ['explorer_01'],
            'slicer_icd': ['explorer_01'],
            'case_list_01': ['slicer_cpt', 'slicer_icd']
        }
    };
    
    return [pattern];
};

/**
 * Pattern: Severity Concentration
 */
const detectSeverityConcentration = (cases, concentrationThreshold = 0.6) => {
    const severityCounts = {};
    cases.forEach(c => {
        const sev = c.overall_final_category || 'UNKNOWN';
        severityCounts[sev] = (severityCounts[sev] || 0) + 1;
    });
    
    const patterns = [];
    Object.entries(severityCounts).forEach(([severity, count]) => {
        const ratio = count / cases.length;
        if (ratio >= concentrationThreshold && severity !== '0_IDEAL') {
            const pattern = {
                id: `severity-concentration-${severity}`,
                type: 'severity_concentration',
                severity: ratio > 0.7 ? 'high' : 'medium',
                title: `${Math.round(ratio * 100)}% of cases are ${severity.replace(/_/g, ' ')}`,
                description: `${count} out of ${cases.length} cases have severity "${severity}". This concentration may indicate a systemic issue with a specific code type or category.`,
                stats: {
                    caseCount: count,
                    ratio,
                    severityLevel: severity
                },
                filterToApply: {
                    field: 'overall_final_category',
                    operator: 'equals',
                    value: severity
                },
                matchingCaseIds: cases.filter(c => c.overall_final_category === severity).map(c => c.case_id)
            };
            
            // Suggested configuration for severity concentration
            pattern.suggestedConfiguration = {
                id: generateConfigId(),
                name: `Investigate: ${severity.replace(/_/g, ' ')} Cases`,
                question: `Why are so many cases in the ${severity.replace(/_/g, ' ')} category?`,
                description: pattern.description,
                version: 1,
                isDefault: false,
                createdAt: new Date().toISOString(),
                updatedAt: new Date().toISOString(),
                
                global: { ruleId: null },
                
                tiles: [
                    {
                        id: 'summary_01',
                        type: 'summary',
                        title: 'Summary',
                        layout: BASE_LAYOUTS.comparison.summary,
                        settings: { scoreField: 'total_new_score' },
                        filters: [],
                        selection: null
                    },
                    {
                        id: 'explorer_01',
                        type: 'explorer',
                        title: `${severity.replace(/_/g, ' ')} Distribution`,
                        layout: BASE_LAYOUTS.comparison.explorer,
                        settings: {
                            xField: 'overall_final_category',
                            yField: 'total_new_score',
                            colorField: 'overall_final_category',
                            sizeField: 'count',
                            aggregation: { enabled: true }
                        },
                        filters: [],
                        selection: null
                    },
                    {
                        id: 'kaleidoscope_01',
                        type: 'kaleidoscope',
                        title: 'Kaleidoscope',
                        layout: BASE_LAYOUTS.comparison.kaleidoscope,
                        settings: {},
                        filters: [],
                        selection: null
                    },
                    {
                        id: 'slicer_cpt',
                        type: 'slicer',
                        title: 'CPT Codes',
                        layout: BASE_LAYOUTS.comparison.slicer_cpt,
                        settings: {
                            labelType: 'cpt',
                            yAxis: 'code',
                            stackBy: 'assessment',
                            sortBy: 'total_desc',
                            minOccurrences: 1
                        },
                        filters: [],
                        selection: null
                    },
                    {
                        id: 'slicer_icd',
                        type: 'slicer',
                        title: 'ICD Codes',
                        layout: BASE_LAYOUTS.comparison.slicer_icd,
                        settings: {
                            labelType: 'icd',
                            yAxis: 'code',
                            stackBy: 'assessment',
                            sortBy: 'total_desc',
                            minOccurrences: 1
                        },
                        filters: [],
                        selection: null
                    },
                    {
                        id: 'case_list_01',
                        type: 'case_list',
                        title: `${severity.replace(/_/g, ' ')} Cases`,
                        layout: BASE_LAYOUTS.comparison.case_list,
                        settings: {
                            sortColumn: 'total_new_score',
                            sortDirection: 'asc',
                            pageSize: 25
                        },
                        filters: [
                            { field: 'overall_final_category', operator: 'equals', value: severity }
                        ],
                        selection: null
                    }
                ],
                
                connections: {
                    'explorer_01': ['summary_01'],
                    'slicer_cpt': ['explorer_01'],
                    'slicer_icd': ['explorer_01'],
                    'case_list_01': ['slicer_cpt', 'slicer_icd']
                }
            };
            
            patterns.push(pattern);
        }
    });
    
    return patterns;
};

/**
 * Main Pattern Detection Function
 * Runs all detection algorithms and aggregates results
 */
export const detectPatterns = (cases) => {
    if (!cases || cases.length === 0) return [];
    
    const allPatterns = [
        // High error rate codes
        ...detectHighErrorRateCodes(cases, 'cpt', 0.3, 3),
        ...detectHighErrorRateCodes(cases, 'icd', 0.3, 3),
        
        // Never predicted codes
        ...detectNeverPredictedCodes(cases, 'cpt', 2),
        ...detectNeverPredictedCodes(cases, 'icd', 3),
        
        // Score outliers
        ...detectScoreOutliers(cases, 2),
        
        // Low recall cases
        ...detectLowRecallCases(cases, 0.4),
        
        // Severity concentration
        ...detectSeverityConcentration(cases, 0.6)
    ];
    
    // Sort by severity (high first) then by case count
    const severityOrder = { high: 0, medium: 1, low: 2 };
    return allPatterns.sort((a, b) => {
        const sevDiff = severityOrder[a.severity] - severityOrder[b.severity];
        if (sevDiff !== 0) return sevDiff;
        return b.stats.caseCount - a.stats.caseCount;
    });
};

export default detectPatterns;
