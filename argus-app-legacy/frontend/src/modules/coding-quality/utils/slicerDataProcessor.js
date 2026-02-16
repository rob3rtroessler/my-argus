// argus-app/frontend/src/modules/coding-quality/utils/slicerDataProcessor.js

import { scaleOrdinal, schemeCategory10 } from 'd3';

export const processSlicerData = (cases, config) => {
    if (!cases || cases.length === 0) return [];

    // 1. Extract Labels
    const labels = extractLabels(cases, config.labelType);
    
    // 2. Aggregate
    const aggregated = aggregateLabels(labels, config.yAxis, config.stackBy);
    
    // 3. Filter by Min Occurrences
    const filtered = aggregated.filter(d => d.total >= (config.minOccurrences || 1));
    
    // 4. Sort
    const sorted = sortData(filtered, config.sortBy);
    
    return sorted;
};

// Color Schemes
const SEVERITY_COLORS = {
    '0_IDEAL': '#28a745',
    '1_LOW': '#17a2b8',
    '2_MEDIUM': '#ffc107',
    '3_HIGH': '#fd7e14',
    '5_CRITICAL': '#dc3545'
};

const CODE_TYPE_COLORS = {
    'ICD': '#973DDA',
    'CPT': '#FE6E4E',
    'MOD': '#CFC17F'
};

// Helper to get color based on stack key
export const getStackColor = (key, stackBy) => {
    if (stackBy === 'assessment' || stackBy === 'newCategory' || stackBy === 'severity') {
        // Updated Logic:
        // 1. "ideal" (case insensitive) -> Green
        // 2. Starts with "Added:" -> Yellow (False Negative)
        // 3. Else -> Red (False Positive - not ideal and not added)
        
        const upperKey = key.toUpperCase();
        if (upperKey.includes('IDEAL')) return SEVERITY_COLORS['0_IDEAL'];
        if (upperKey.startsWith('ADDED:')) return SEVERITY_COLORS['2_MEDIUM']; // Yellow
        
        // Default to Red for other errors (False Positives, Removed, Wrong, etc.)
        return SEVERITY_COLORS['5_CRITICAL']; 
    }
    
    if (stackBy === 'codeType') {
        return CODE_TYPE_COLORS[key] || '#999';
    }
    
    // Fallback to categorical colors
    const colorScale = scaleOrdinal(schemeCategory10);
    return colorScale(key);
};

/**
 * Extracts individual labels (codes) from a list of cases.
 * 
 * @param {Array} cases - Array of case objects
 * @param {String} labelType - 'all', 'icd', 'cpt', 'modifier'
 * @returns {Array} Array of label objects
 */
export const extractLabels = (cases, labelType = 'all') => {
    const labels = [];
    
    const codeTypes = labelType === 'all' ? ['ICD', 'CPT', 'MOD'] :
                      labelType === 'icd' ? ['ICD'] :
                      labelType === 'cpt' ? ['CPT'] :
                      labelType === 'modifier' ? ['MOD'] : [];
    
    cases.forEach(c => {
        codeTypes.forEach(type => {
            // Determine key based on type (backend uses 'modifier', frontend often uses 'mod')
            const fieldName = type === 'MOD' ? 'modifier' : type.toLowerCase();
            const key = `mapped_${fieldName}_v1`;
            const v1 = c[key];
            
            if (!v1 || !v1.codes || v1.codes.length === 0) {
                return; 
            }
            
            v1.codes.forEach((code, i) => {
                labels.push({
                    code: code,
                    codeType: type,
                    assessment: v1.assessments?.[i] || 'UNKNOWN',
                    original: v1.original?.[i] || false,
                    errorScore: v1.new_error_score?.[i] || 0,
                    // Map legacy_error_categories to a 'severity' field for consistency
                    severity: v1.legacy_error_categories?.[i] || 'UNKNOWN', 
                    newCategory: v1.new_category?.[i] || 'UNKNOWN',
                    caseId: c.case_id,
                    // Include raw case for potential drill-down
                    _case: c 
                });
            });
        });
    });
    
    return labels;
};

/**
 * Aggregates labels into groups for visualization.
 * 
 * @param {Array} labels - Array of label objects
 * @param {String} yAxis - Field to group by on Y-axis (e.g., 'assessment', 'code')
 * @param {String} stackBy - Field to stack by (e.g., 'codeType', 'newCategory')
 * @returns {Array} Aggregated data for D3
 */
export const aggregateLabels = (labels, yAxis, stackBy) => {
    // 1. Group by Y-Axis Key
    const groups = {};
    
    labels.forEach(label => {
        const yKey = label[yAxis] || 'Unknown';
        if (!groups[yKey]) {
            groups[yKey] = {
                yKey: yKey,
                total: 0,
                stacks: {},
                // Store case IDs for filtering
                caseIds: new Set() 
            };
        }
        
        groups[yKey].total += 1;
        groups[yKey].caseIds.add(label.caseId);
        
        // 2. Group by Stack Key
        let stackKey = '_all';
        if (stackBy !== 'none') {
            stackKey = label[stackBy] || 'Unknown';
        }
        
        if (!groups[yKey].stacks[stackKey]) {
            groups[yKey].stacks[stackKey] = {
                count: 0,
                caseIds: new Set()
            };
        }
        
        groups[yKey].stacks[stackKey].count += 1;
        groups[yKey].stacks[stackKey].caseIds.add(label.caseId);
    });
    
    return Object.values(groups);
};

/**
 * Sorts aggregated data.
 * 
 * @param {Array} data - Aggregated data
 * @param {String} sortBy - 'total_desc', 'total_asc', 'alpha'
 * @returns {Array} Sorted data
 */
export const sortData = (data, sortBy) => {
    const sorted = [...data]; // Copy
    if (sortBy === 'total_desc') {
        return sorted.sort((a, b) => b.total - a.total);
    } else if (sortBy === 'total_asc') {
        return sorted.sort((a, b) => a.total - b.total);
    } else if (sortBy === 'alpha') {
        return sorted.sort((a, b) => String(a.yKey).localeCompare(String(b.yKey)));
    }
    return sorted;
};

