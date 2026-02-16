/**
 * Default Kaleidoscope Configurations
 * 
 * Static tile arrangements - no filters, just layout/settings/connections.
 * Filters are applied separately via Detected Patterns (Shards).
 */

export const DEFAULT_CONFIGURATIONS = [
    {
        // ═══════════════════════════════════════════════════════════════
        // CONFIGURATION 1: Default View
        // Standard overview with CPT and ICD slicers
        // ═══════════════════════════════════════════════════════════════
        id: 'config-default',
        name: 'Default View',
        description: 'Standard overview with score distribution, dual code slicers, and case list.',
        version: 1,
        isDefault: true,
        isGlobal: true,
        isPublic: true,
        
        tileFlow: ['Summary', 'Explorer', 'CPT Slicer', 'ICD Slicer', 'Case List'],

        global: { ruleId: null },

        tiles: [
            {
                id: 'summary_01',
                type: 'summary',
                title: 'Summary',
                layout: {
                    lg: { x: 0, y: 0, w: 6, h: 10 },
                    md: { x: 0, y: 0, w: 10, h: 12 }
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
                    lg: { x: 6, y: 0, w: 4, h: 10 },
                    md: { x: 0, y: 12, w: 7, h: 12 }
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
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: {
                    lg: { x: 10, y: 0, w: 2, h: 10 },
                    md: { x: 7, y: 12, w: 3, h: 12 }
                },
                settings: {},
                filters: [],
                selection: null
            },
            {
                id: 'slicer_cpt',
                type: 'slicer',
                title: 'CPT Slicer',
                layout: {
                    lg: { x: 0, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 24, w: 5, h: 10 }
                },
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
                title: 'ICD Slicer',
                layout: {
                    lg: { x: 4, y: 10, w: 4, h: 9 },
                    md: { x: 5, y: 24, w: 5, h: 10 }
                },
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
                title: 'Case List',
                layout: {
                    lg: { x: 8, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 34, w: 10, h: 10 }
                },
                settings: {
                    sortColumn: 'total_new_score',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],

        connections: {
            'explorer_01': ['summary_01'],
            'slicer_cpt': ['summary_01', 'explorer_01'],
            'slicer_icd': ['summary_01', 'explorer_01'],
            'case_list_01': ['summary_01', 'explorer_01', 'slicer_cpt', 'slicer_icd']
        }
    },

    {
        // ═══════════════════════════════════════════════════════════════
        // CONFIGURATION 2: Initial Assessment
        // Compact view starting with assessment distribution
        // ═══════════════════════════════════════════════════════════════
        id: 'config-initial-assessment',
        name: 'Initial Assessment',
        description: 'Start with assessment breakdown to identify error patterns before drilling into codes.',
        version: 1,
        isDefault: true,
        isGlobal: true,
        isPublic: true,
        
        tileFlow: ['Summary', 'Assessment', 'Explorer', 'Case List'],

        global: { ruleId: null },

        tiles: [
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
                id: 'slicer_assessment',
                type: 'slicer',
                title: 'Assessment',
                layout: {
                    lg: { x: 4, y: 0, w: 4, h: 10 },
                    md: { x: 0, y: 10, w: 6, h: 10 }
                },
                settings: {
                    labelType: 'all',
                    yAxis: 'assessment',
                    stackBy: 'codeType',
                    sortBy: 'total_desc',
                    minOccurrences: 1
                },
                filters: [],
                selection: null
            },
            {
                id: 'explorer_01',
                type: 'explorer',
                title: 'Explorer',
                layout: {
                    lg: { x: 8, y: 0, w: 2, h: 10 },
                    md: { x: 6, y: 10, w: 4, h: 10 }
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
                id: 'kaleidoscope_01',
                type: 'kaleidoscope',
                title: 'Kaleidoscope',
                layout: {
                    lg: { x: 10, y: 0, w: 2, h: 10 },
                    md: { x: 0, y: 20, w: 3, h: 10 }
                },
                settings: {},
                filters: [],
                selection: null
            },
            {
                id: 'case_list_01',
                type: 'case_list',
                title: 'Case List',
                layout: {
                    lg: { x: 0, y: 10, w: 12, h: 8 },
                    md: { x: 3, y: 20, w: 7, h: 10 }
                },
                settings: {
                    sortColumn: 'total_new_score',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],

        connections: {
            'slicer_assessment': ['summary_01'],
            'explorer_01': ['summary_01', 'slicer_assessment'],
            'case_list_01': ['summary_01', 'slicer_assessment', 'explorer_01']
        }
    },

    {
        // ═══════════════════════════════════════════════════════════════
        // CONFIGURATION 3: CPT Deep Dive
        // ICD overview with CPT drill-through analysis
        // ═══════════════════════════════════════════════════════════════
        id: 'config-cpt-deep-dive',
        name: 'CPT Deep Dive',
        description: 'ICD overview with cascading CPT drill-through for comprehensive code analysis.',
        version: 2,
        isDefault: true,
        isGlobal: true,
        isPublic: true,
        
        tileFlow: ['Summary', 'Explorer', 'ICD Slicer', 'CPT Slicer', 'CPT Drill Through', 'Case List'],

        global: { ruleId: null },

        tiles: [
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
                id: 'slicer_icd_overview',
                type: 'slicer',
                title: 'ICD Slicer',
                layout: {
                    lg: { x: 7, y: 0, w: 3, h: 10 },
                    md: { x: 0, y: 22, w: 5, h: 10 }
                },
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
            {
                id: 'slicer_cpt',
                type: 'slicer',
                title: 'CPT Slicer',
                layout: {
                    lg: { x: 0, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 32, w: 4, h: 10 }
                },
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
                id: 'slicer_cpt_drill',
                type: 'slicer',
                title: 'CPT Drill Through',
                layout: {
                    lg: { x: 4, y: 10, w: 4, h: 9 },
                    md: { x: 4, y: 32, w: 3, h: 10 }
                },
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
                id: 'case_list_01',
                type: 'case_list',
                title: 'Case List',
                layout: {
                    lg: { x: 8, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 42, w: 10, h: 10 }
                },
                settings: {
                    sortColumn: 'cpt_new_score',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],

        connections: {
            'explorer_01': ['summary_01'],
            'slicer_icd_overview': ['explorer_01'],
            'slicer_cpt': ['slicer_icd_overview'],
            'slicer_cpt_drill': ['slicer_cpt'],
            'case_list_01': ['slicer_cpt_drill']
        }
    },

    {
        // ═══════════════════════════════════════════════════════════════
        // CONFIGURATION 4: ICD Deep Dive
        // CPT overview with ICD drill-through analysis
        // ═══════════════════════════════════════════════════════════════
        id: 'config-icd-deep-dive',
        name: 'ICD Deep Dive',
        description: 'CPT overview with cascading ICD drill-through for comprehensive code analysis.',
        version: 2,
        isDefault: true,
        isGlobal: true,
        isPublic: true,
        
        tileFlow: ['Summary', 'Explorer', 'CPT Slicer', 'ICD Slicer', 'ICD Drill Through', 'Case List'],

        global: { ruleId: null },

        tiles: [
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
                id: 'slicer_cpt_overview',
                type: 'slicer',
                title: 'CPT Slicer',
                layout: {
                    lg: { x: 7, y: 0, w: 3, h: 10 },
                    md: { x: 0, y: 22, w: 5, h: 10 }
                },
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
            {
                id: 'slicer_icd',
                type: 'slicer',
                title: 'ICD Slicer',
                layout: {
                    lg: { x: 0, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 32, w: 4, h: 10 }
                },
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
                id: 'slicer_icd_drill',
                type: 'slicer',
                title: 'ICD Drill Through',
                layout: {
                    lg: { x: 4, y: 10, w: 4, h: 9 },
                    md: { x: 4, y: 32, w: 3, h: 10 }
                },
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
                title: 'Case List',
                layout: {
                    lg: { x: 8, y: 10, w: 4, h: 9 },
                    md: { x: 0, y: 42, w: 10, h: 10 }
                },
                settings: {
                    sortColumn: 'icd_new_score',
                    sortDirection: 'asc',
                    pageSize: 25
                },
                filters: [],
                selection: null
            }
        ],

        connections: {
            'explorer_01': ['summary_01'],
            'slicer_cpt_overview': ['explorer_01'],
            'slicer_icd': ['slicer_cpt_overview'],
            'slicer_icd_drill': ['slicer_icd'],
            'case_list_01': ['slicer_icd_drill']
        }
    }
];

export default DEFAULT_CONFIGURATIONS;
