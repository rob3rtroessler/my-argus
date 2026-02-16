/**
 * Code Filter Utilities
 * 
 * Handles filtering cases by:
 * - CPT codes (mapped_cpt_v1.codes)
 * - ICD codes (mapped_icd_v1.codes)
 * - Modifiers (mapped_mod_v1.codes or similar)
 * - Assessment Semantic (TP, FN, FP)
 * - Assessment Detailed (cpt_new_category, overall_final_category)
 */

/**
 * Extract codes from a case for a given field type
 */
const extractCodesFromCase = (caseData, field) => {
    switch (field) {
        case 'cpt':
            return caseData?.mapped_cpt_v1?.codes || [];
        case 'icd':
            return caseData?.mapped_icd_v1?.codes || [];
        case 'modifier':
            return caseData?.mapped_mod_v1?.codes || caseData?.modifiers || [];
        default:
            return [];
    }
};

/**
 * Get semantic assessment category for a case (TP, FN, FP)
 */
const getSemanticAssessment = (caseData) => {
    const category = caseData?.overall_final_category || caseData?.cpt_new_category || '';
    const upper = category.toUpperCase();
    
    if (upper.includes('IDEAL') || upper === '0_IDEAL') return 'TP';
    if (upper.startsWith('ADDED:') || upper.includes('ADDED')) return 'FN';
    // Everything else (REMOVED, WRONG, etc.) is FP
    return 'FP';
};

/**
 * Get detailed assessment category for a case
 */
const getDetailedAssessment = (caseData) => {
    return caseData?.overall_final_category || caseData?.cpt_new_category || '';
};

/**
 * Check if a single filter matches a case
 */
const matchesFilter = (caseData, filter) => {
    const { field, operator, value } = filter;
    
    if (!value || !value.trim()) return true; // Empty filter matches all
    
    const filterValue = value.trim().toUpperCase();
    
    // Handle code fields (CPT, ICD, MOD)
    if (['cpt', 'icd', 'modifier'].includes(field)) {
        const codes = extractCodesFromCase(caseData, field).map(c => c.toUpperCase());
        
        switch (operator) {
            case 'is_in':
            case 'contains_any': // Legacy support
                return codes.includes(filterValue);
            case 'is_not_in':
            case 'not_contains': // Legacy support
                return !codes.includes(filterValue);
            case 'is_exactly':
            case 'exactly': // Legacy support
                return codes.length === 1 && codes[0] === filterValue;
            default:
                return true;
        }
    }
    
    // Handle semantic assessment (TP, FN, FP)
    if (field === 'assessment_semantic') {
        const semantic = getSemanticAssessment(caseData);
        
        switch (operator) {
            case 'equals':
                return semantic === filterValue;
            case 'not_equals':
                return semantic !== filterValue;
            default:
                return true;
        }
    }
    
    // Handle detailed assessment category
    if (field === 'assessment_detailed') {
        const detailed = getDetailedAssessment(caseData).toUpperCase();
        
        switch (operator) {
            case 'equals':
                return detailed === filterValue;
            case 'not_equals':
                return detailed !== filterValue;
            default:
                return true;
        }
    }
    
    return true;
};

/**
 * Apply all filters to a list of cases
 * All filters must match (AND logic)
 */
export const applyCodeFilters = (cases, filters) => {
    if (!cases || cases.length === 0) return cases;
    if (!filters || filters.length === 0) return cases;
    
    // Filter out empty filters
    const validFilters = filters.filter(f => f.value && f.value.trim());
    if (validFilters.length === 0) return cases;
    
    return cases.filter(caseData => 
        validFilters.every(filter => matchesFilter(caseData, filter))
    );
};

/**
 * Extract available values from cases for autocomplete
 */
export const extractAvailableValues = (cases) => {
    if (!cases || cases.length === 0) {
        return {
            cpt: [],
            icd: [],
            modifier: [],
            assessment_semantic: ['TP', 'FN', 'FP'],
            assessment_detailed: []
        };
    }
    
    const cptSet = new Set();
    const icdSet = new Set();
    const modSet = new Set();
    const detailedSet = new Set();
    
    cases.forEach(c => {
        // CPT codes
        (c?.mapped_cpt_v1?.codes || []).forEach(code => cptSet.add(code));
        
        // ICD codes
        (c?.mapped_icd_v1?.codes || []).forEach(code => icdSet.add(code));
        
        // Modifiers
        (c?.mapped_mod_v1?.codes || c?.modifiers || []).forEach(code => modSet.add(code));
        
        // Detailed assessment
        const detailed = c?.overall_final_category || c?.cpt_new_category;
        if (detailed) detailedSet.add(detailed);
    });
    
    return {
        cpt: Array.from(cptSet).sort(),
        icd: Array.from(icdSet).sort(),
        modifier: Array.from(modSet).sort(),
        assessment_semantic: ['TP', 'FN', 'FP'],
        assessment_detailed: Array.from(detailedSet).sort()
    };
};

export default applyCodeFilters;
