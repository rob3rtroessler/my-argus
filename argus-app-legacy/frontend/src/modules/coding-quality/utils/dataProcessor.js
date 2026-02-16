import { computeCategories, getCategory } from '../constants/rubricLookup';

/**
 * Column name mapping from new table schema to expected frontend schema.
 * New table uses cleaner names; we map to maintain compatibility.
 */
const COLUMN_MAPPINGS = {
  // Scores: rubric_points -> new_score
  icd_rubric_points: 'icd_new_score',
  cpt_rubric_points: 'cpt_new_score',
  modifier_rubric_points: 'modifier_new_score',
  total_rubric_points: 'total_new_score',
  
  // Acceptability
  icd_acceptability: 'icd_new_acceptability',
  cpt_acceptability: 'cpt_new_acceptability',
  modifier_acceptability: 'modifier_new_acceptability',
  total_acceptability: 'new_acceptability',
};

/**
 * Compute the new_category array for a code type's assessments.
 * @param {string[]} assessments - Array of assessment strings
 * @param {string} labelType - 'icd', 'cpt', or 'modifier'
 * @returns {string[]} Array of category strings
 */
const computeCategoryArray = (assessments, labelType) => {
  if (!assessments || !Array.isArray(assessments)) return [];
  return assessments.map(assessment => getCategory(labelType, assessment) || '0_IDEAL');
};

/**
 * Deep clone the code struct and add new_category if missing.
 * @param {Object} codeStruct - The icd_v1, cpt_v1, or modifier_v1 object
 * @param {string} labelType - 'icd', 'cpt', or 'modifier'
 * @returns {Object} New object with new_category added
 */
const processCodeStruct = (codeStruct, labelType) => {
  if (!codeStruct) return null;
  
  // Create a shallow copy of the struct
  const processed = { ...codeStruct };
  
  // Compute new_category from assessments if not present
  if (!processed.new_category && processed.assessments) {
    processed.new_category = computeCategoryArray(processed.assessments, labelType);
  }
  
  return processed;
};

/**
 * Derives the Original and Ideal sets of codes from a case object
 * and calculates performance metrics (Precision, Recall, F1).
 * 
 * IMPORTANT: This function creates a NEW object - it does NOT mutate the input.
 * 
 * @param {Object} rawCaseData - The raw case object from the API
 * @returns {Object} - The augmented case with original_codes, ideal_codes, and metrics
 */
export const processCaseData = (rawCaseData) => {
    if (!rawCaseData) return null;

    // Create a shallow copy of the raw data (don't mutate original!)
    const caseData = { ...rawCaseData };

    // Map new column names to expected names for backward compatibility
    Object.entries(COLUMN_MAPPINGS).forEach(([newName, oldName]) => {
      if (caseData[newName] !== undefined && caseData[oldName] === undefined) {
        caseData[oldName] = caseData[newName];
      }
    });

    // Process code structs - creates NEW objects with new_category computed
    const types = ['cpt', 'icd', 'modifier'];
    types.forEach(type => {
      const key = `${type}_v1`;
      if (caseData[key]) {
        // Create processed copy with new_category
        const processed = processCodeStruct(caseData[key], type);
        caseData[key] = processed;
        // Also create the mapped_* alias
        caseData[`mapped_${key}`] = processed;
      }
    });

    // Compute category fields (max of each type's new_category array)
    const categories = computeCategories(caseData);
    Object.assign(caseData, categories);

    const original_codes = { cpt: [], icd: [], modifier: [] };
    const ideal_codes = { cpt: [], icd: [], modifier: [] };

    types.forEach(type => {
        // Support both old (mapped_*_v1) and new (*_v1) column names
        const mapping = caseData[`mapped_${type}_v1`] || caseData[`${type}_v1`];

        if (mapping && mapping.codes) {
            mapping.codes.forEach((code, index) => {
                // 0. Extract properties
                const category = mapping.new_category && mapping.new_category[index];
                const isOriginal = mapping.original && mapping.original[index];
                const isIdeal = category === '0_IDEAL';
                const hasPenalty = !isIdeal;

                // 1. Build Original Set (Predicted)
                if (isOriginal) {
                    original_codes[type].push(code);
                }

                // 2. Build Ideal Set (Ground Truth)
                // This logic is derived to ensure Set Math produces the user's desired TP/FP/FN definitions:
                // TP (Original & Ideal) -> Include in Ideal
                // FP (Original & Penalty) -> Exclude from Ideal
                // FN (Added & Penalty) -> Include in Ideal
                
                let shouldBeInIdeal = false;

                if (isOriginal) {
                    // If Original: It is a TP only if it is Ideal.
                    if (isIdeal) shouldBeInIdeal = true;
                } else {
                    // If Added: It is a FN only if it has a Penalty.
                    // (User: "As long as that non-original code also came with a penalty, it is a false negative.")
                    if (hasPenalty) shouldBeInIdeal = true;
                }

                if (shouldBeInIdeal) {
                    ideal_codes[type].push(code);
                }
            });
        }
    });

    // Helper to compute TP, FP, FN
    const computeMetrics = (original, ideal) => {
        const originalSet = new Set(original);
        const idealSet = new Set(ideal);
        
        let tp = 0;
        let fp = 0;
        let fn = 0;

        // TP: In both
        // FP: In Original, not Ideal
        originalSet.forEach(code => {
            if (idealSet.has(code)) {
                tp++;
            } else {
                fp++;
            }
        });

        // FN: In Ideal, not Original
        idealSet.forEach(code => {
            if (!originalSet.has(code)) {
                fn++;
            }
        });

        return { tp, fp, fn };
    };

    // Calculate Scores Helper
    const calculateScores = (m) => {
        const p = (m.tp + m.fp) > 0 ? m.tp / (m.tp + m.fp) : 0;
        const r = (m.tp + m.fn) > 0 ? m.tp / (m.tp + m.fn) : 0;
        const f1 = (p + r) > 0 ? (2 * p * r) / (p + r) : 0;
        return {
            precision: parseFloat(p.toFixed(2)),
            recall: parseFloat(r.toFixed(2)),
            f1: parseFloat(f1.toFixed(2))
        };
    };

    // Calculate per-category metrics
    const cptMetrics = computeMetrics(original_codes.cpt, ideal_codes.cpt);
    const icdMetrics = computeMetrics(original_codes.icd, ideal_codes.icd);
    const modMetrics = computeMetrics(original_codes.modifier, ideal_codes.modifier);

    const detailMetrics = {
        cpt: { ...cptMetrics, ...calculateScores(cptMetrics) },
        icd: { ...icdMetrics, ...calculateScores(icdMetrics) },
        modifier: { ...modMetrics, ...calculateScores(modMetrics) },
    };

    // Aggregate for Case Level
    const case_metrics = {
        tp: detailMetrics.cpt.tp + detailMetrics.icd.tp + detailMetrics.modifier.tp,
        fp: detailMetrics.cpt.fp + detailMetrics.icd.fp + detailMetrics.modifier.fp,
        fn: detailMetrics.cpt.fn + detailMetrics.icd.fn + detailMetrics.modifier.fn,
    };

    const scores = calculateScores(case_metrics);

    return {
        ...caseData,
        original_codes,
        ideal_codes,
        metrics: {
            ...case_metrics, // tp, fp, fn
            ...scores,       // precision, recall, f1
            detail: detailMetrics // { cpt: {tp, fp, fn, precision, recall, f1}, ... }
        }
    };
};

/**
 * Processes an array of cases.
 */
export const processCases = (cases) => {
    if (!cases) return [];
    return cases.map(processCaseData);
};
