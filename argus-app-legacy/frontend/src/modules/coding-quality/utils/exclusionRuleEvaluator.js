/**
 * Exclusion Rule Evaluator
 * 
 * Evaluates exclusion rules against cases to determine which cases
 * should be excluded from acceptability calculations.
 */

/**
 * Check if a single condition matches a case
 * 
 * @param {Object} condition - { codeType: 'icd'|'cpt'|'modifier', operator: string, value: string }
 * @param {Object} caseData - The case to evaluate
 * @returns {boolean} - True if condition matches
 */
const evaluateCondition = (condition, caseData) => {
    const { codeType, operator, value } = condition;
    
    if (!value?.trim()) return false;
    
    // Get the codes array from the case based on code type
    let codes = [];
    
    if (codeType === 'icd') {
        // Check mapped_icd_v1.codes or icd_v1.codes
        const icdData = caseData.mapped_icd_v1 || caseData.icd_v1;
        codes = icdData?.codes || [];
    } else if (codeType === 'cpt') {
        const cptData = caseData.mapped_cpt_v1 || caseData.cpt_v1;
        codes = cptData?.codes || [];
    } else if (codeType === 'modifier') {
        const modData = caseData.mapped_modifier_v1 || caseData.modifier_v1;
        codes = modData?.codes || [];
    }
    
    // Normalize value for comparison
    const searchValue = value.trim().toUpperCase();
    
    // Check each code against the condition
    return codes.some(code => {
        const normalizedCode = (code || '').toString().toUpperCase();
        
        switch (operator) {
            case 'equals':
                return normalizedCode === searchValue;
            case 'contains':
                return normalizedCode.includes(searchValue);
            case 'starts_with':
                return normalizedCode.startsWith(searchValue);
            case 'ends_with':
                return normalizedCode.endsWith(searchValue);
            default:
                return false;
        }
    });
};

/**
 * Evaluate a rule against a case
 * 
 * @param {Object} rule - { conditions: Array, logic: 'AND'|'OR' }
 * @param {Object} caseData - The case to evaluate
 * @returns {boolean} - True if case should be excluded
 */
const evaluateRule = (rule, caseData) => {
    const { conditions = [], logic = 'AND' } = rule;
    
    if (conditions.length === 0) return false;
    
    if (logic === 'OR') {
        // ANY condition must match
        return conditions.some(condition => evaluateCondition(condition, caseData));
    } else {
        // ALL conditions must match (AND)
        return conditions.every(condition => evaluateCondition(condition, caseData));
    }
};

/**
 * Apply exclusion rules to cases
 * 
 * @param {Array} cases - Array of case objects
 * @param {Array} rules - Array of enabled exclusion rules
 * @returns {Object} - { includedCases, excludedCases, exclusionMap }
 */
export const applyExclusionRules = (cases, rules) => {
    const enabledRules = rules.filter(r => r.is_enabled);
    
    if (!cases || cases.length === 0 || enabledRules.length === 0) {
        return {
            includedCases: cases || [],
            excludedCases: [],
            exclusionMap: {},
            excludedCount: 0,
        };
    }
    
    const includedCases = [];
    const excludedCases = [];
    const exclusionMap = {}; // case_id -> [matching rule names]
    
    cases.forEach(caseData => {
        const matchingRules = enabledRules.filter(rule => evaluateRule(rule, caseData));
        
        if (matchingRules.length > 0) {
            excludedCases.push(caseData);
            exclusionMap[caseData.case_id] = matchingRules.map(r => r.rule_name);
        } else {
            includedCases.push(caseData);
        }
    });
    
    return {
        includedCases,
        excludedCases,
        exclusionMap,
        excludedCount: excludedCases.length,
    };
};

/**
 * Calculate adjusted acceptability metrics after applying exclusion rules
 * 
 * @param {Array} includedCases - Cases after exclusions
 * @param {number} threshold - Acceptability threshold (default 9.8)
 * @returns {Object} - Adjusted metrics for total, icd, cpt, modifier
 */
export const calculateAdjustedAcceptability = (includedCases, threshold = 9.8) => {
    if (!includedCases || includedCases.length === 0) {
        return {
            total: { acceptable: 0, total: 0, rate: 0 },
            icd: { acceptable: 0, total: 0, rate: 0 },
            cpt: { acceptable: 0, total: 0, rate: 0 },
            modifier: { acceptable: 0, total: 0, rate: 0 },
        };
    }
    
    const calculateForField = (field) => {
        const casesWithScore = includedCases.filter(c => c[field] != null);
        const acceptable = casesWithScore.filter(c => c[field] >= threshold).length;
        const total = casesWithScore.length;
        const rate = total > 0 ? (acceptable / total) * 100 : 0;
        return { acceptable, total, rate };
    };
    
    return {
        total: calculateForField('total_new_score'),
        icd: calculateForField('icd_new_score'),
        cpt: calculateForField('cpt_new_score'),
        modifier: calculateForField('modifier_new_score'),
    };
};

/**
 * Calculate delta between original and adjusted metrics
 * 
 * @param {Array} allCases - Original cases
 * @param {Array} includedCases - Cases after exclusions
 * @param {number} threshold - Acceptability threshold
 * @returns {Object} - Deltas for cases and acceptability
 */
export const calculateDeltas = (allCases, includedCases, threshold = 9.8) => {
    const originalTotal = allCases?.length || 0;
    const adjustedTotal = includedCases?.length || 0;
    const casesDelta = adjustedTotal - originalTotal;
    
    const originalAcceptable = allCases?.filter(c => (c.total_new_score || 0) >= threshold).length || 0;
    const adjustedAcceptable = includedCases?.filter(c => (c.total_new_score || 0) >= threshold).length || 0;
    
    const originalRate = originalTotal > 0 ? (originalAcceptable / originalTotal) * 100 : 0;
    const adjustedRate = adjustedTotal > 0 ? (adjustedAcceptable / adjustedTotal) * 100 : 0;
    const acceptabilityDelta = adjustedRate - originalRate;
    
    return {
        casesDelta,
        acceptabilityDelta,
        originalCases: originalTotal,
        adjustedCases: adjustedTotal,
        originalRate,
        adjustedRate,
    };
};

export default {
    applyExclusionRules,
    calculateAdjustedAcceptability,
    calculateDeltas,
};

