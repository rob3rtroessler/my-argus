/**
 * Rubric lookup table for computing severity categories from assessments.
 * 
 * This is used client-side to compute:
 * - icd_final_category
 * - cpt_final_category  
 * - modifier_final_category
 * - overall_final_category
 * 
 * Categories are ordered: 0_IDEAL < 1_LOW < 2_MEDIUM < 3_HIGH < 5_CRITICAL
 */

// Category order for comparison (lower index = less severe)
export const CATEGORY_ORDER = [
  '0_IDEAL',
  '1_LOW', 
  '2_MEDIUM',
  '3_HIGH',
  '5_CRITICAL'
];

// Full rubric lookup keyed by `${labelType}_${assessment}`
export const RUBRIC_LOOKUP = {
  // ─────────────────────────────────────────────────────────────────────────
  // ICD (Diagnosis) Assessments
  // ─────────────────────────────────────────────────────────────────────────
  'icd_IDEAL': { category: '0_IDEAL', points: 0 },
  'icd_UNNECESSARY': { category: '1_LOW', points: 0.06 },
  'icd_UNSPECIFIED': { category: '1_LOW', points: 0.18 },
  'icd_NON-PRIMARY SHOULD BE PRIMARY': { category: '1_LOW', points: 0 },
  'icd_ICD GUIDELINE ERROR': { category: '2_MEDIUM', points: 0.25 },
  'icd_INVALID AS PRIMARY': { category: '2_MEDIUM', points: 0.25 },
  'icd_INCIDENTAL FINDING AS PRIMARY': { category: '2_MEDIUM', points: 0.25 },
  'icd_HISTORY OF VS CURRENT': { category: '2_MEDIUM', points: 0.25 },
  'icd_WRONG SPECIFICITY OR LATERALITY': { category: '2_MEDIUM', points: 0.25 },
  'icd_UNCERTAIN SIGN/SYMPTOM': { category: '3_HIGH', points: 0.5 },
  'icd_NOT DOCUMENTED SIGN/SYMPTOM': { category: '3_HIGH', points: 0.5 },
  'icd_NEGATED SIGN/SYMPTOM': { category: '3_HIGH', points: 0.5 },
  'icd_UNCERTAIN OTHER DIAGNOSIS': { category: '3_HIGH', points: 1 },
  'icd_NOT DOCUMENTED OTHER DIAGNOSIS': { category: '3_HIGH', points: 1 },
  'icd_NEGATED OTHER DIAGNOSIS': { category: '3_HIGH', points: 1 },
  'icd_UNCERTAIN CANCER/AIDS/STDS': { category: '5_CRITICAL', points: 2 },
  'icd_NOT DOCUMENTED CANCER/AIDS/STDS': { category: '5_CRITICAL', points: 2 },
  'icd_NEGATED CANCER/AIDS/STDS': { category: '5_CRITICAL', points: 2 },
  'icd_Added: PRIMARY': { category: '2_MEDIUM', points: 0 },
  'icd_Added: NON PRIMARY': { category: '1_LOW', points: 0.06 },
  'icd_Added: INCIDENTAL FINDING': { category: '1_LOW', points: 0.02 },

  // ─────────────────────────────────────────────────────────────────────────
  // CPT (Procedure) Assessments
  // ─────────────────────────────────────────────────────────────────────────
  'cpt_IDEAL': { category: '0_IDEAL', points: 0 },
  'cpt_INVALID AS PRIMARY': { category: '2_MEDIUM', points: 0.25 },
  'cpt_NON-PAYABLE FOR FFS': { category: '2_MEDIUM', points: 0.25 },
  'cpt_USED FOR TRACKING PURPOSES ONLY': { category: '2_MEDIUM', points: 0.25 },
  'cpt_UNBUNDLED': { category: '2_MEDIUM', points: 0.25 },
  'cpt_MISSING OR INVALID ATTESTATION': { category: '2_MEDIUM', points: 0.25 },
  'cpt_SPLIT/SHARED SERVICE NON-BILLABLE PROVIDER': { category: '3_HIGH', points: 0.5 },
  'cpt_WRONG E/M CATEGORY': { category: '3_HIGH', points: 0.5 },
  'cpt_INCORRECT CPT UNITS REPORTED': { category: '3_HIGH', points: 1 },
  'cpt_OVERCODED 1 E/M OR CPT LEVEL': { category: '3_HIGH', points: 1 },
  'cpt_UNDERCODED 1 E/M LEVEL OR CPT LEVEL': { category: '3_HIGH', points: 1 },
  'cpt_OVERCODED 2+ E/M LEVELS OR CPT LEVEL': { category: '5_CRITICAL', points: 1.5 },
  'cpt_UNDERCODED 2+ E/M LEVELS OR CPT LEVEL': { category: '5_CRITICAL', points: 1.5 },
  'cpt_DOCUMENTATION REQUIREMENT NOT MET': { category: '3_HIGH', points: 1 },
  'cpt_NOT DOCUMENTED': { category: '5_CRITICAL', points: 2 },
  'cpt_Added: MISSED CPT': { category: '3_HIGH', points: 1 },
  'cpt_Added: ADDITIONAL UNIT(S) OF CODED CPT': { category: '3_HIGH', points: 0 },
  'cpt_Added: CORRECT E/M LEVEL OR CPT LEVEL (WRONG LEVEL CODED)': { category: '3_HIGH', points: 0 },
  'cpt_COMBINED NOTE': { category: '1_LOW', points: 0 },

  // ─────────────────────────────────────────────────────────────────────────
  // Modifier Assessments
  // ─────────────────────────────────────────────────────────────────────────
  'modifier_IDEAL': { category: '0_IDEAL', points: 0 },
  'modifier_INCORRECT': { category: '1_LOW', points: 0.18 },
  'modifier_MISSED': { category: '1_LOW', points: 0.18 },
};

/**
 * Get the category for a specific assessment.
 * @param {string} labelType - 'icd', 'cpt', or 'modifier'
 * @param {string} assessment - The assessment string
 * @returns {string|null} The category or null if not found
 */
export const getCategory = (labelType, assessment) => {
  const key = `${labelType}_${assessment}`;
  return RUBRIC_LOOKUP[key]?.category || null;
};

/**
 * Get the maximum (most severe) category from a list of assessments.
 * @param {string[]} assessments - Array of assessment strings
 * @param {string} labelType - 'icd', 'cpt', or 'modifier'
 * @returns {string} The highest severity category, or '0_IDEAL' if none found
 */
export const getMaxCategory = (assessments, labelType) => {
  if (!assessments || !Array.isArray(assessments) || assessments.length === 0) {
    return '0_IDEAL';
  }

  let maxIndex = 0;
  
  for (const assessment of assessments) {
    const category = getCategory(labelType, assessment);
    if (category) {
      const categoryIndex = CATEGORY_ORDER.indexOf(category);
      if (categoryIndex > maxIndex) {
        maxIndex = categoryIndex;
      }
    }
  }

  return CATEGORY_ORDER[maxIndex];
};

/**
 * Get the max category from an array of category strings.
 * @param {string[]} categories - Array of category strings like ['0_IDEAL', '1_LOW', ...]
 * @returns {string} The highest severity category
 */
export const getMaxFromCategoryArray = (categories) => {
  if (!categories || !Array.isArray(categories) || categories.length === 0) {
    return '0_IDEAL';
  }
  
  let maxIndex = 0;
  for (const cat of categories) {
    const idx = CATEGORY_ORDER.indexOf(cat);
    if (idx > maxIndex) maxIndex = idx;
  }
  return CATEGORY_ORDER[maxIndex];
};

/**
 * Compute all category fields for a case.
 * Uses pre-computed new_category arrays from the database.
 * Falls back to assessment lookup if new_category is not present.
 * 
 * @param {Object} caseData - The case object with icd_v1, cpt_v1, modifier_v1
 * @returns {Object} Object with icd_final_category, cpt_final_category, modifier_final_category, overall_final_category
 */
export const computeCategories = (caseData) => {
  // Use pre-computed new_category arrays from DB if available
  const icdCategories = caseData.icd_v1?.new_category;
  const cptCategories = caseData.cpt_v1?.new_category;
  const modifierCategories = caseData.modifier_v1?.new_category;

  // Get max category for each type
  const icd_final_category = icdCategories 
    ? getMaxFromCategoryArray(icdCategories)
    : getMaxCategory(caseData.icd_v1?.assessments || [], 'icd');
    
  const cpt_final_category = cptCategories
    ? getMaxFromCategoryArray(cptCategories)
    : getMaxCategory(caseData.cpt_v1?.assessments || [], 'cpt');
    
  const modifier_final_category = modifierCategories
    ? getMaxFromCategoryArray(modifierCategories)
    : getMaxCategory(caseData.modifier_v1?.assessments || [], 'modifier');

  // Overall is the max of all three
  const allCategories = [icd_final_category, cpt_final_category, modifier_final_category];
  let maxIndex = 0;
  for (const cat of allCategories) {
    const idx = CATEGORY_ORDER.indexOf(cat);
    if (idx > maxIndex) maxIndex = idx;
  }
  const overall_final_category = CATEGORY_ORDER[maxIndex];

  return {
    icd_final_category,
    cpt_final_category,
    modifier_final_category,
    overall_final_category,
  };
};

