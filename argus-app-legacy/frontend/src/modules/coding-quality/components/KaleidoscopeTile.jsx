import React, { useState, useMemo, forwardRef, useCallback, useEffect } from 'react';
import { Spinner } from 'react-bootstrap';
import { useSearchParams } from 'react-router-dom';

// Layout & UI
import TileWrapper from '@/components/layout/TileWrapper';

// Local Components
import SaveConfigModal from './kaleidoscope/SaveConfigModal';
import ExclusionRulesModal from './kaleidoscope/ExclusionRulesModal';

// Data & Utils
import { DEFAULT_CONFIGURATIONS } from './kaleidoscope/defaultConfigurations';
import { detectPatterns } from './kaleidoscope/patternDetection';
import { applyExclusionRules, calculateDeltas } from '../utils/exclusionRuleEvaluator';
import { processCases } from '../utils/dataProcessor';

// Hooks & Context
import { 
    useCodingQualitySummary,
    useConfigurations,
    useCreateConfiguration,
    useDeleteConfiguration,
    useExclusionRules
} from '../api/queries';
import { useCaseFilters } from '../context/CaseFilterContext';
import { TILE_TYPES } from '../constants/tileRegistry';

/**
 * Configuration Item Component (Inline Expand)
 */
const ConfigurationItem = ({ config, isActive, isExpanded, onToggle, onLoad, onDelete, isDeleting }) => {
    return (
        <div 
            className="rounded mb-2 overflow-hidden"
            style={{ 
                border: `1px solid ${isActive ? 'var(--cmx-purple)' : 'var(--line)'}`,
                backgroundColor: isActive ? 'color-mix(in srgb, var(--cmx-purple) 5%, white)' : 'white',
                transition: 'all 0.15s ease',
                opacity: isDeleting ? 0.5 : 1
            }}
        >
            {/* Header Row */}
            <div 
                className="d-flex align-items-center px-3 py-2"
                style={{ cursor: 'pointer' }}
                onClick={onToggle}
            >
                <span 
                    className="me-2"
                    style={{ 
                        width: 10, 
                        height: 10, 
                        borderRadius: '50%',
                        backgroundColor: isActive ? 'var(--cmx-purple)' : 'transparent',
                        border: `2px solid ${isActive ? 'var(--cmx-purple)' : '#adb5bd'}`
                    }}
                />
                <span className="flex-grow-1 small fw-medium text-truncate" style={{ color: 'var(--ink)' }}>
                    {config.name}
                </span>
                {/* Visibility icons - simple grey icons */}
                <div className="d-flex gap-1 me-2" style={{ fontSize: '11px', color: '#adb5bd' }}>
                    {config.isGlobal ? (
                        <i className="bi bi-globe2" title="Global - all datasets"></i>
                    ) : (
                        <i className="bi bi-pin-map" title="This dataset only"></i>
                    )}
                    {config.isPublic ? (
                        <i className="bi bi-people" title="Shared with team"></i>
                    ) : !config.isDefault && (
                        <i className="bi bi-lock" title="Private"></i>
                    )}
                </div>
                <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'} text-muted small`}></i>
            </div>

            {/* Expanded Content */}
            {isExpanded && (
                <div 
                    className="px-3 pb-3 pt-1"
                    style={{ 
                        borderTop: '1px solid var(--line)',
                        backgroundColor: 'var(--chip)'
                    }}
                >
                    {/* Creator info */}
                    {config.userEmail && (
                        <div className="small text-muted mb-2" style={{ fontSize: '10px' }}>
                            <i className="bi bi-person me-1"></i>
                            {config.userEmail}
                        </div>
                    )}
                    
                    {/* Tile Flow Visualization */}
                    {config.tileFlow && (
                        <div 
                            className="mb-2 p-2 rounded d-flex flex-wrap align-items-center gap-1"
                            style={{ 
                                backgroundColor: 'white',
                                border: '1px solid var(--line)',
                                fontSize: '10px'
                            }}
                        >
                            {config.tileFlow.map((tile, idx) => (
                                <React.Fragment key={idx}>
                                    <span 
                                        className="px-2 py-1 rounded"
                                        style={{ 
                                            backgroundColor: 'color-mix(in srgb, var(--cmx-purple) 10%, white)',
                                            color: 'var(--cmx-purple)',
                                            fontWeight: 500
                                        }}
                                    >
                                        {tile}
                                    </span>
                                    {idx < config.tileFlow.length - 1 && (
                                        <i className="bi bi-arrow-right text-muted" style={{ fontSize: '8px' }}></i>
                                    )}
                                </React.Fragment>
                            ))}
                        </div>
                    )}
                    
                    <p className="small text-muted mb-3" style={{ lineHeight: 1.4 }}>
                        {config.description}
                    </p>
                    <div className="d-flex gap-2">
                        <button
                            className="btn btn-sm flex-grow-1"
                            style={{ 
                                backgroundColor: 'var(--cmx-purple)', 
                                color: 'white',
                                border: 'none'
                            }}
                            onClick={(e) => {
                                e.stopPropagation();
                                onLoad(config);
                            }}
                            disabled={isDeleting}
                        >
                            <i className="bi bi-box-arrow-in-down me-1"></i>
                            Load
                        </button>
                        {!config.isDefault && (
                            <button
                                className="btn btn-sm btn-outline-danger"
                                onClick={(e) => {
                                    e.stopPropagation();
                                    onDelete(config.id);
                                }}
                                disabled={isDeleting}
                            >
                                {isDeleting ? (
                                    <span className="spinner-border spinner-border-sm" role="status"></span>
                                ) : (
                                    <i className="bi bi-trash"></i>
                                )}
                            </button>
                        )}
                    </div>
                </div>
            )}
        </div>
    );
};

/**
 * Pattern type labels for shards
 */
const SHARD_TYPE_LABELS = {
    high_error_rate: { label: 'High Error', color: '#dc3545', icon: 'bi-exclamation-triangle' },
    never_predicted: { label: 'Never Predicted', color: '#6f42c1', icon: 'bi-eye-slash' },
    score_outlier: { label: 'Score Outlier', color: '#fd7e14', icon: 'bi-graph-down' },
    low_recall: { label: 'Low Recall', color: '#0d6efd', icon: 'bi-bullseye' },
    severity_concentration: { label: 'Severity Cluster', color: '#20c997', icon: 'bi-layers' }
};

/**
 * Shard Item Component (Inline Expand)
 * A "shard" is a fragment of data that stands out and needs attention
 */
const ShardItem = ({ shard, isExpanded, onToggle, onApply }) => {
    const severityColors = {
        high: { bg: '#dc354520', border: '#dc3545' },
        medium: { bg: '#ffc10720', border: '#ffc107' },
        low: { bg: '#19875420', border: '#198754' }
    };
    const colors = severityColors[shard.severity] || severityColors.medium;
    const typeInfo = SHARD_TYPE_LABELS[shard.type] || { label: 'Issue', color: '#6c757d', icon: 'bi-exclamation-circle' };
    const hasConfig = !!shard.suggestedConfiguration;

    return (
        <div 
            className="rounded mb-2 overflow-hidden"
            style={{ 
                border: `1px solid ${colors.border}40`,
                backgroundColor: colors.bg,
                transition: 'all 0.15s ease'
            }}
        >
            {/* Header Row - Code → CPT/ICD → [spacer] → Cases → Error Label */}
            <div 
                className="d-flex align-items-center gap-2 px-3 py-2"
                style={{ cursor: 'pointer' }}
                onClick={onToggle}
            >
                {/* Code (plain text, monospace) */}
                {shard.stats?.code && (
                    <span 
                        style={{ 
                            fontSize: '12px', 
                            fontFamily: '"SF Mono", "Monaco", "Inconsolata", monospace',
                            fontWeight: 600,
                            color: 'var(--ink)'
                        }}
                    >
                        {shard.stats.code}
                    </span>
                )}
                
                {/* Code Type (CPT/ICD) - muted distinction */}
                {shard.stats?.codeType && (
                    <span 
                        className="badge"
                        style={{ 
                            fontSize: '8px', 
                            backgroundColor: 'var(--chip)',
                            color: '#6c757d',
                            fontWeight: 500,
                            padding: '2px 4px',
                            border: '1px solid var(--line)'
                        }}
                    >
                        {shard.stats.codeType.toUpperCase()}
                    </span>
                )}
                
                {/* Spacer */}
                <span className="flex-grow-1"></span>
                
                {/* Case Count - white pill on right */}
                <span 
                    className="badge"
                    style={{ 
                        fontSize: '9px', 
                        backgroundColor: 'white',
                        color: '#495057',
                        fontWeight: 500,
                        padding: '2px 6px',
                        border: '1px solid var(--line)'
                    }}
                >
                    {shard.stats?.caseCount || 0} cases
                </span>
                
                {/* Error Type Label - using correct assessment colors */}
                <span 
                    className="badge"
                    style={{ 
                        fontSize: '9px', 
                        backgroundColor: shard.type === 'never_predicted' 
                            ? '#ffc107'  // FN color (amber)
                            : shard.stats?.fpCount > shard.stats?.fnCount 
                                ? '#dc3545'  // FP color (red)
                                : '#ffc107', // FN color (amber)
                        color: shard.type === 'never_predicted' || shard.stats?.fnCount >= (shard.stats?.fpCount || 0)
                            ? '#000'  // Dark text on amber
                            : '#fff', // White text on red
                        fontWeight: 600,
                        padding: '2px 6px'
                    }}
                >
                    {shard.type === 'never_predicted' 
                        ? '100% FN' 
                        : shard.stats?.errorRate !== undefined 
                            ? `${Math.round(shard.stats.errorRate * 100)}% error`
                            : typeInfo.label
                    }
                </span>
                
                {/* Expand/collapse chevron */}
                <i className={`bi bi-chevron-${isExpanded ? 'up' : 'down'} text-muted small`}></i>
            </div>

            {/* Expanded Content */}
            {isExpanded && (
                <div 
                    className="px-3 pb-3 pt-2"
                    style={{ borderTop: `1px solid ${colors.border}30` }}
                >
                    {/* Description */}
                    <p className="small text-muted mb-3" style={{ lineHeight: 1.5 }}>
                        {shard.description}
                    </p>

                    {/* Combined action button with config info */}
                    <button
                        className="btn btn-sm w-100 d-flex align-items-center justify-content-between"
                        style={{ 
                            backgroundColor: '#dc3545', 
                            color: 'white',
                            border: 'none',
                            padding: '8px 12px'
                        }}
                        onClick={(e) => {
                            e.stopPropagation();
                            onApply(shard);
                        }}
                    >
                        <span style={{ fontWeight: 500 }}>
                            {hasConfig ? shard.suggestedConfiguration.name : 'Apply Filter'}
                        </span>
                        {hasConfig && (
                            <span style={{ fontSize: '10px', opacity: 0.8 }}>
                                {shard.suggestedConfiguration.tiles?.length || 0} tiles →
                            </span>
                        )}
                    </button>
                </div>
            )}
        </div>
    );
};

/**
 * Kaleidoscope Tile
 * 
 * Meta tile for managing configurations and pattern detection.
 * Does NOT participate in the filter chain - it controls the system.
 */
const KaleidoscopeTile = forwardRef(({ 
    style, 
    className, 
    id, 
    title = "Kaleidoscope", 
    isEditMode, 
    onRemove, 
    onTitleChange,
    // Callbacks from CodingQualityPage
    onApplyConfig,
    onCaptureConfig,
    // Current state from CodingQualityPage (for saving)
    currentTiles,
    currentLayouts,
    currentConnections,
    children, 
    ...gridProps 
}, ref) => {
    // URL State
    const [searchParams] = useSearchParams();
    const ruleId = searchParams.get('rule_id');

    // Global Filter Context
    const { setFilter, filters, updateConnections, clearAllFilters } = useCaseFilters();

    // Local State
    const [activeTab, setActiveTab] = useState('configurations'); // 'configurations', 'patterns', or 'rules'
    const [activeConfigId, setActiveConfigId] = useState('config-default');
    const [expandedConfigId, setExpandedConfigId] = useState(null);
    const [expandedPatternId, setExpandedPatternId] = useState(null);
    const [showSaveModal, setShowSaveModal] = useState(false);
    const [showRulesModal, setShowRulesModal] = useState(false);
    const [isSaving, setIsSaving] = useState(false);
    const [deletingConfigId, setDeletingConfigId] = useState(null);

    // API: Fetch user configurations from backend
    const { data: userConfigsRaw = [], isLoading: isLoadingConfigs } = useConfigurations(ruleId, {
        includeGlobal: true
    });
    
    // API: Fetch exclusion rules for the current rule_id
    const { data: exclusionRules = [], refetch: refetchRules } = useExclusionRules(ruleId, {
        includeDisabled: true
    });
    
    // LOCAL state for toggling rules (fast, no API calls)
    // Initialize from database defaults, then user can toggle freely
    const [localEnabledIds, setLocalEnabledIds] = useState(new Set());
    
    // Sync local state when rules load from database (only on initial load)
    useEffect(() => {
        if (exclusionRules.length > 0 && localEnabledIds.size === 0) {
            const enabledFromDb = new Set(
                exclusionRules.filter(r => r.is_enabled).map(r => r.rule_id_pk)
            );
            setLocalEnabledIds(enabledFromDb);
        }
    }, [exclusionRules]);
    
    // Reset local state when rule_id changes
    useEffect(() => {
        setLocalEnabledIds(new Set());
    }, [ruleId]);
    
    // Fast toggle handler (local only, no API)
    const handleToggleRule = useCallback((ruleIdPk, isEnabled) => {
        setLocalEnabledIds(prev => {
            const next = new Set(prev);
            if (isEnabled) {
                next.add(ruleIdPk);
            } else {
                next.delete(ruleIdPk);
            }
            return next;
        });
    }, []);
    
    // Derive enabled count from local state
    const enabledRulesCount = localEnabledIds.size;
    
    // Get rules with local enabled state applied
    const rulesWithLocalState = useMemo(() => {
        return exclusionRules.map(rule => ({
            ...rule,
            is_enabled: localEnabledIds.has(rule.rule_id_pk)
        }));
    }, [exclusionRules, localEnabledIds]);

    // API: Mutations
    const createConfigMutation = useCreateConfiguration();
    const deleteConfigMutation = useDeleteConfiguration();

    // Transform API response to match expected format
    const userConfigs = useMemo(() => {
        return userConfigsRaw.map(config => {
            // Parse config_json if it's a string
            let parsedConfig = {};
            try {
                parsedConfig = typeof config.config_json === 'string' 
                    ? JSON.parse(config.config_json) 
                    : config.config_json;
            } catch (e) {
                console.warn('Failed to parse config_json for config:', config.config_id);
            }
            
            return {
                // Database fields
                id: `db-${config.config_id}`,
                dbId: config.config_id,
                name: config.config_name,
                description: config.config_description,
                isDefault: false,
                isPublic: config.is_public,
                isGlobal: config.is_global,
                createdAt: config.created_at,
                updatedAt: config.updated_at,
                userEmail: config.user_email,
                // Parsed config content
                ...parsedConfig
            };
        });
    }, [userConfigsRaw]);

    // All configurations (default + user from API)
    const allConfigurations = useMemo(() => {
        return [...DEFAULT_CONFIGURATIONS, ...userConfigs];
    }, [userConfigs]);

    // Data Fetching
    const { data: cases, isLoading } = useCodingQualitySummary(ruleId);

    // Calculate exclusion impact (cases excluded, acceptability change)
    // Uses LOCAL toggle state for instant feedback
    const exclusionImpact = useMemo(() => {
        if (!cases || cases.length === 0 || enabledRulesCount === 0) {
            return { 
                excludedCount: 0, 
                casesDelta: 0, 
                acceptabilityDelta: 0,
                originalRate: 0,
                adjustedRate: 0 
            };
        }
        const processed = processCases(cases);
        // Use rulesWithLocalState which has local toggle state applied
        const result = applyExclusionRules(processed, rulesWithLocalState);
        const deltas = calculateDeltas(processed, result.includedCases, 9.8);
        return {
            excludedCount: result.excludedCount,
            ...deltas
        };
    }, [cases, rulesWithLocalState, enabledRulesCount]);

    // Detect Patterns
    const detectedPatterns = useMemo(() => {
        if (!cases || cases.length === 0) return [];
        return detectPatterns(cases);
    }, [cases]);

    // Handle loading a configuration (NEW: Full schema support)
    const handleLoadConfig = useCallback((config) => {
        console.group(`🔮 KALEIDOSCOPE: Loading Configuration "${config.name}"`);
        console.log('📋 Full Configuration Object:', JSON.parse(JSON.stringify(config)));
        console.log('❓ Question:', config.question);
        console.log('📝 Description:', config.description);
        console.log('');
        console.log('🌐 Global:', config.global);
        console.log('🧱 Tiles:', config.tiles?.length || 0, 'tiles');
        config.tiles?.forEach(t => {
            console.log(`   • ${t.id} (${t.type}): "${t.title}"`);
            console.log(`     Layout:`, t.layout?.lg || 'not set');
            console.log(`     Settings:`, t.settings);
            console.log(`     Filters:`, t.filters?.length || 0);
        });
        console.log('🔗 Connections:', config.connections);
        console.log('');
        
        // 1. Set as active
        setActiveConfigId(config.id);
        console.log('✓ Set active config ID:', config.id);

        // 2. Apply the full configuration via callback
        if (onApplyConfig) {
            console.log('✓ Calling onApplyConfig with full configuration...');
            onApplyConfig(config);
        } else {
            console.warn('⚠️ onApplyConfig callback not provided!');
            console.warn('   Configuration will NOT be applied.');
        }

        console.log('─────────────────────────────────');
        console.log('✅ Configuration load complete');
        console.groupEnd();
    }, [onApplyConfig]);

    // Handle applying a pattern (uses suggested configuration if available)
    const handleApplyPattern = useCallback((pattern) => {
        console.group(`🎯 KALEIDOSCOPE: Investigating Pattern "${pattern.title}"`);
        console.log('Pattern:', pattern);
        
        // If the pattern has a suggested configuration, use it
        if (pattern.suggestedConfiguration && onApplyConfig) {
            console.log('📐 Using suggested configuration:', pattern.suggestedConfiguration.name);
            console.log('   Tiles:', pattern.suggestedConfiguration.tiles?.length || 0);
            console.log('   Connections:', Object.keys(pattern.suggestedConfiguration.connections || {}).length);
            
            // Apply the full configuration
            handleLoadConfig(pattern.suggestedConfiguration);
        } else {
            // Fallback: Just apply the filter
            console.log('⚠️ No suggested configuration - applying simple filter');
            const filter = pattern.filterToApply;
            setFilter('kaleidoscope', {
                field: filter.field,
                operator: filter.operator,
                value: filter.value,
                patternId: pattern.id,
                patternTitle: pattern.title
            });
        }
        
        console.groupEnd();
    }, [setFilter, onApplyConfig, handleLoadConfig]);

    // Handle saving configuration (API version)
    const handleSaveConfig = useCallback(async (metadata) => {
        console.group('💾 KALEIDOSCOPE: Saving Configuration to API');
        setIsSaving(true);
        
        try {
            // Build tiles array from currentTiles and currentLayouts
            const tiles = (currentTiles || []).map(tile => {
                // Get layout for this tile from each breakpoint
                const tileLayout = {};
                Object.keys(currentLayouts || {}).forEach(bp => {
                    const layoutItem = currentLayouts[bp]?.find(l => l.i === tile.id);
                    if (layoutItem) {
                        tileLayout[bp] = {
                            x: layoutItem.x,
                            y: layoutItem.y,
                            w: layoutItem.w,
                            h: layoutItem.h
                        };
                    }
                });

                return {
                    id: tile.id,
                    type: tile.type,
                    title: tile.title,
                    layout: tileLayout,
                    settings: tile.config || {},
                    filters: [],
                    selection: tile.selection || null
                };
            });

            // Build complete connections map
            const allTileIds = (currentTiles || []).map(t => t.id);
            const completeConnections = {};
            allTileIds.forEach(tileId => {
                completeConnections[tileId] = currentConnections?.[tileId] || [];
            });

            // Build tileFlow from layout order
            const lgLayout = currentLayouts?.lg || [];
            const sortedTiles = [...(currentTiles || [])].sort((a, b) => {
                const layoutA = lgLayout.find(l => l.i === a.id);
                const layoutB = lgLayout.find(l => l.i === b.id);
                if (!layoutA || !layoutB) return 0;
                if (layoutA.y !== layoutB.y) return layoutA.y - layoutB.y;
                return layoutA.x - layoutB.x;
            });
            const tileFlow = sortedTiles
                .filter(t => t.type !== 'kaleidoscope')
                .map(t => t.title);

            // Build the config JSON content
            const configContent = {
                version: 1,
                tileFlow,
                global: { ruleId: ruleId },
                tiles: tiles,
                connections: completeConnections
            };

            console.log('📋 Configuration content:', configContent);

            // Call API mutation
            const result = await createConfigMutation.mutateAsync({
                configName: metadata.name,
                configDescription: metadata.description,
                ruleId: metadata.isGlobal ? null : ruleId,
                isGlobal: metadata.isGlobal || false,
                isPublic: metadata.isPublic || false,
                configJson: configContent
            });

            console.log('✅ Configuration saved to API:', result);
            setActiveConfigId(`db-${result.config_id}`);
            
            // Close modal on success
            setShowSaveModal(false);
            
        } catch (error) {
            console.error('❌ Failed to save configuration:', error);
            // Show specific error message
            const errorMessage = error?.response?.data?.detail 
                || error?.message 
                || 'Unknown error occurred';
            alert(`Failed to save configuration: ${errorMessage}`);
            // Keep modal open on error so user can retry
        } finally {
            setIsSaving(false);
            console.groupEnd();
        }
    }, [currentTiles, currentLayouts, currentConnections, ruleId, createConfigMutation]);

    // Handle deleting a user configuration (API version)
    const handleDeleteConfig = useCallback(async (configId) => {
        // Extract database ID from our prefixed ID
        const dbId = configId.startsWith('db-') ? parseInt(configId.replace('db-', '')) : null;
        
        if (!dbId) {
            console.warn('Cannot delete default configuration');
            return;
        }
        
        setDeletingConfigId(configId);
        
        try {
            await deleteConfigMutation.mutateAsync({ configId: dbId });
            console.log('✅ Configuration deleted:', configId);
            
            if (activeConfigId === configId) {
                setActiveConfigId('config-default');
            }
        } catch (error) {
            console.error('❌ Failed to delete configuration:', error);
            const errorMessage = error?.response?.data?.detail 
                || error?.message 
                || 'Unknown error occurred';
            alert(`Failed to delete configuration: ${errorMessage}`);
        } finally {
            setDeletingConfigId(null);
        }
    }, [activeConfigId, deleteConfigMutation]);

    // Current state summary for save modal display
    const currentStateSummary = useMemo(() => ({
        tileCount: currentTiles?.length || 0,
        connectionCount: Object.keys(currentConnections || {}).length,
        ruleId: ruleId
    }), [currentTiles, currentConnections, ruleId]);

    return (
        <TileWrapper 
            ref={ref}
            style={style}
            className={className}
            title={title}
            accent="purple"
            id={id}
            tileType={TILE_TYPES.KALEIDOSCOPE}
            isEditMode={isEditMode}
            onRemove={onRemove}
            onTitleChange={onTitleChange}
            {...gridProps}
        >
            {/* Scoped styles for thin scrollbar */}
            <style>{`
                .kaleidoscope-scroll-container {
                    scrollbar-width: thin;
                    scrollbar-color: rgba(0,0,0,0.15) transparent;
                }
                .kaleidoscope-scroll-container::-webkit-scrollbar {
                    width: 6px;
                }
                .kaleidoscope-scroll-container::-webkit-scrollbar-track {
                    background: transparent;
                }
                .kaleidoscope-scroll-container::-webkit-scrollbar-thumb {
                    background-color: rgba(0,0,0,0.15);
                    border-radius: 3px;
                }
                .kaleidoscope-scroll-container::-webkit-scrollbar-thumb:hover {
                    background-color: rgba(0,0,0,0.3);
                }
            `}</style>
            <div 
                className="h-100 d-flex flex-column overflow-hidden p-3"
                style={{ 
                    fontFamily: '"Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
                    fontSize: '13px'
                }}
            >
                {isLoading || isLoadingConfigs ? (
                    <div className="h-100 d-flex align-items-center justify-content-center">
                        <Spinner animation="border" size="sm" style={{ color: 'var(--cmx-purple)' }} />
                        <span className="ms-2 small text-muted">
                            {isLoadingConfigs ? 'Loading configurations...' : 'Loading data...'}
                        </span>
                    </div>
                ) : !ruleId ? (
                    <div className="text-center text-muted small mt-4">
                        <i className="bi bi-diagram-3 d-block fs-3 mb-2" style={{ opacity: 0.3 }}></i>
                        Select a rule to see configurations and patterns
                    </div>
                ) : (
                    <>
                        {/* TAB NAVIGATION */}
                        <div 
                            className="d-flex justify-content-center mb-3"
                            style={{ 
                                borderBottom: '1px solid var(--line)',
                                marginLeft: '-0.75rem',
                                marginRight: '-0.75rem',
                                paddingLeft: '0.75rem',
                                paddingRight: '0.75rem'
                            }}
                        >
                            <button
                                className="btn btn-sm px-3 py-2 position-relative"
                                style={{
                                    background: 'none',
                                    border: 'none',
                                    borderBottom: activeTab === 'configurations' ? '2px solid var(--cmx-purple)' : '2px solid transparent',
                                    borderRadius: 0,
                                    color: activeTab === 'configurations' ? 'var(--cmx-purple)' : '#6c757d',
                                    fontWeight: activeTab === 'configurations' ? 600 : 400,
                                    fontSize: '11px',
                                    letterSpacing: '0.3px',
                                    textTransform: 'uppercase',
                                    marginBottom: '-1px',
                                    transition: 'all 0.15s ease'
                                }}
                                onClick={() => setActiveTab('configurations')}
                            >
                                Configs
                                <span 
                                    className="ms-1"
                                    style={{ 
                                        fontSize: '9px',
                                        backgroundColor: activeTab === 'configurations' ? 'var(--cmx-purple)' : '#adb5bd',
                                        color: 'white',
                                        borderRadius: '8px',
                                        padding: '1px 5px',
                                        fontWeight: 600
                                    }}
                                >
                                    {allConfigurations.length}
                                </span>
                            </button>
                            <button
                                className="btn btn-sm px-3 py-2 position-relative"
                                style={{
                                    background: 'none',
                                    border: 'none',
                                    borderBottom: activeTab === 'patterns' ? '2px solid #dc3545' : '2px solid transparent',
                                    borderRadius: 0,
                                    color: activeTab === 'patterns' ? '#dc3545' : '#6c757d',
                                    fontWeight: activeTab === 'patterns' ? 600 : 400,
                                    fontSize: '11px',
                                    letterSpacing: '0.3px',
                                    textTransform: 'uppercase',
                                    marginBottom: '-1px',
                                    transition: 'all 0.15s ease'
                                }}
                                onClick={() => setActiveTab('patterns')}
                            >
                                Findings
                                <span 
                                    className="ms-1"
                                    style={{ 
                                        fontSize: '9px',
                                        backgroundColor: activeTab === 'patterns' ? '#dc3545' : '#adb5bd',
                                        color: 'white',
                                        borderRadius: '8px',
                                        padding: '1px 5px',
                                        fontWeight: 600
                                    }}
                                >
                                    {detectedPatterns.length}
                                </span>
                            </button>
                            <button
                                className="btn btn-sm px-3 py-2 position-relative"
                                style={{
                                    background: 'none',
                                    border: 'none',
                                    borderBottom: activeTab === 'rules' ? '2px solid var(--cmx-coral)' : '2px solid transparent',
                                    borderRadius: 0,
                                    color: activeTab === 'rules' ? 'var(--cmx-coral)' : '#6c757d',
                                    fontWeight: activeTab === 'rules' ? 600 : 400,
                                    fontSize: '11px',
                                    letterSpacing: '0.3px',
                                    textTransform: 'uppercase',
                                    marginBottom: '-1px',
                                    transition: 'all 0.15s ease'
                                }}
                                onClick={() => setActiveTab('rules')}
                            >
                                Rules
                                <span 
                                    className="ms-1"
                                    style={{ 
                                        fontSize: '9px',
                                        backgroundColor: activeTab === 'rules' ? 'var(--cmx-coral)' : '#adb5bd',
                                        color: 'white',
                                        borderRadius: '8px',
                                        padding: '1px 5px',
                                        fontWeight: 600
                                    }}
                                >
                                    {enabledRulesCount}
                                </span>
                            </button>
                        </div>

                        {/* TAB CONTENT */}
                        <div className="flex-grow-1 d-flex flex-column overflow-hidden">
                            {/* CONFIGURATIONS TAB */}
                            {activeTab === 'configurations' && (
                                <>
                                    <div className="d-flex justify-content-center mb-2">
                                        <button
                                            className="btn btn-sm"
                                            style={{ 
                                                fontSize: '11px',
                                                color: 'var(--cmx-purple)',
                                                backgroundColor: 'color-mix(in srgb, var(--cmx-purple) 8%, white)',
                                                border: '1px solid color-mix(in srgb, var(--cmx-purple) 20%, white)',
                                                padding: '4px 10px'
                                            }}
                                            onClick={() => setShowSaveModal(true)}
                                            title="Save current layout as a new configuration"
                                        >
                                            Save current configuration
                                            <i className="bi bi-floppy ms-1"></i>
                                        </button>
                                    </div>
                                    
                                    {/* Scrollable config list - scrollbar only visible on hover */}
                                    <div 
                                        className="flex-grow-1 kaleidoscope-scroll-container"
                                        style={{
                                            overflowY: 'auto',
                                            overflowX: 'hidden',
                                            marginLeft: '-0.75rem',
                                            marginRight: '-0.75rem',
                                            paddingLeft: '0.75rem',
                                            paddingRight: '0.75rem'
                                        }}
                                    >
                                        {allConfigurations.map(config => (
                                            <ConfigurationItem
                                                key={config.id}
                                                config={config}
                                                isActive={activeConfigId === config.id}
                                                isExpanded={expandedConfigId === config.id}
                                                onToggle={() => setExpandedConfigId(
                                                    expandedConfigId === config.id ? null : config.id
                                                )}
                                                onLoad={handleLoadConfig}
                                                onDelete={handleDeleteConfig}
                                                isDeleting={deletingConfigId === config.id}
                                            />
                                        ))}
                                    </div>
                                </>
                            )}

                            {/* SHARDS TAB */}
                            {activeTab === 'patterns' && (
                                <div 
                                    className="flex-grow-1 kaleidoscope-scroll-container"
                                    style={{
                                        overflowY: 'auto',
                                        overflowX: 'hidden',
                                        marginLeft: '-0.75rem',
                                        marginRight: '-0.75rem',
                                        paddingLeft: '0.75rem',
                                        paddingRight: '0.75rem'
                                    }}
                                >
                                    {detectedPatterns.length === 0 ? (
                                        <div className="text-center text-muted small py-4">
                                            <i className="bi bi-search d-block fs-4 mb-2" style={{ opacity: 0.4, color: 'var(--cmx-purple)' }}></i>
                                            No findings detected
                                            <div className="mt-1" style={{ fontSize: '10px' }}>
                                                All patterns look good!
                                            </div>
                                        </div>
                                    ) : (
                                        <>
                                            <div className="text-center text-muted mb-2" style={{ fontSize: '10px' }}>
                                                click to investigate
                                            </div>
                                            {detectedPatterns.slice(0, 10).map(shard => (
                                                <ShardItem
                                                    key={shard.id}
                                                    shard={shard}
                                                    isExpanded={expandedPatternId === shard.id}
                                                    onToggle={() => setExpandedPatternId(
                                                        expandedPatternId === shard.id ? null : shard.id
                                                    )}
                                                    onApply={handleApplyPattern}
                                                />
                                            ))}
                                            {detectedPatterns.length > 10 && (
                                                <div className="text-center small text-muted py-2">
                                                    +{detectedPatterns.length - 10} more findings
                                                </div>
                                            )}
                                        </>
                                    )}
                                </div>
                            )}
                            
                            {/* RULES TAB */}
                            {activeTab === 'rules' && (
                                <div 
                                    className="flex-grow-1 d-flex flex-column"
                                    style={{ padding: '0.75rem' }}
                                >
                                    {!ruleId ? (
                                        <div className="text-center text-muted small flex-grow-1 d-flex flex-column align-items-center justify-content-center">
                                            <i className="bi bi-shield-slash d-block mb-2" style={{ fontSize: '1.5rem', opacity: 0.4 }}></i>
                                            Select a Rule ID first
                                        </div>
                                    ) : (
                                        <>
                                            {/* Active Rules Count */}
                                            <div 
                                                className="text-center p-2 rounded mb-2"
                                                style={{ 
                                                    backgroundColor: 'rgba(254, 110, 78, 0.05)',
                                                    border: '1px solid rgba(254, 110, 78, 0.15)'
                                                }}
                                            >
                                                <div className="d-flex align-items-center justify-content-center gap-2">
                                                    <i className="bi bi-shield-check" style={{ color: 'var(--cmx-coral)', fontSize: '14px' }}></i>
                                                    <span style={{ fontSize: '16px', fontWeight: 700, color: 'var(--cmx-coral)' }}>
                                                        {enabledRulesCount}
                                                    </span>
                                                    <span style={{ fontSize: '10px', color: '#6c757d', textTransform: 'uppercase' }}>
                                                        Active {enabledRulesCount === 1 ? 'Rule' : 'Rules'}
                                                    </span>
                                                </div>
                                            </div>
                                            
                                            {/* Impact Metrics - only show if there are active rules */}
                                            {enabledRulesCount > 0 && (
                                                <div className="d-flex gap-2 mb-2">
                                                    {/* Cases Excluded */}
                                                    <div 
                                                        className="flex-grow-1 text-center p-2 rounded"
                                                        style={{ backgroundColor: '#f8f9fa' }}
                                                    >
                                                        <div style={{ 
                                                            fontSize: '14px', 
                                                            fontWeight: 700, 
                                                            color: exclusionImpact.excludedCount > 0 ? '#dc3545' : '#6c757d' 
                                                        }}>
                                                            {exclusionImpact.excludedCount > 0 ? `-${exclusionImpact.excludedCount}` : '0'}
                                                        </div>
                                                        <div style={{ fontSize: '9px', color: '#6c757d', textTransform: 'uppercase' }}>
                                                            Cases
                                                        </div>
                                                    </div>
                                                    
                                                    {/* Acceptability Change */}
                                                    <div 
                                                        className="flex-grow-1 text-center p-2 rounded"
                                                        style={{ backgroundColor: '#f8f9fa' }}
                                                    >
                                                        <div style={{ 
                                                            fontSize: '14px', 
                                                            fontWeight: 700, 
                                                            color: exclusionImpact.acceptabilityDelta > 0 ? '#198754' : 
                                                                   exclusionImpact.acceptabilityDelta < 0 ? '#dc3545' : '#6c757d'
                                                        }}>
                                                            {exclusionImpact.acceptabilityDelta > 0 ? '+' : ''}
                                                            {exclusionImpact.acceptabilityDelta.toFixed(1)}%
                                                        </div>
                                                        <div style={{ fontSize: '9px', color: '#6c757d', textTransform: 'uppercase' }}>
                                                            Acceptability
                                                        </div>
                                                    </div>
                                                </div>
                                            )}
                                            
                                            {/* Adjusted Rate Preview */}
                                            {enabledRulesCount > 0 && exclusionImpact.excludedCount > 0 && (
                                                <div 
                                                    className="text-center p-2 rounded mb-2"
                                                    style={{ 
                                                        backgroundColor: 'rgba(25, 135, 84, 0.05)',
                                                        border: '1px solid rgba(25, 135, 84, 0.15)'
                                                    }}
                                                >
                                                    <div style={{ fontSize: '9px', color: '#6c757d', textTransform: 'uppercase', marginBottom: '2px' }}>
                                                        Adjusted Acceptability
                                                    </div>
                                                    <div className="d-flex align-items-center justify-content-center gap-1">
                                                        <span style={{ fontSize: '10px', color: '#adb5bd', textDecoration: 'line-through' }}>
                                                            {exclusionImpact.originalRate.toFixed(1)}%
                                                        </span>
                                                        <i className="bi bi-arrow-right" style={{ fontSize: '10px', color: '#adb5bd' }}></i>
                                                        <span style={{ fontSize: '14px', fontWeight: 700, color: '#198754' }}>
                                                            {exclusionImpact.adjustedRate.toFixed(1)}%
                                                        </span>
                                                    </div>
                                                </div>
                                            )}
                                            
                                            {/* Manage button */}
                                            <button
                                                className="btn btn-sm w-100"
                                                style={{ 
                                                    fontSize: '11px',
                                                    color: 'var(--cmx-coral)',
                                                    backgroundColor: 'color-mix(in srgb, var(--cmx-coral) 8%, white)',
                                                    border: '1px solid color-mix(in srgb, var(--cmx-coral) 20%, white)',
                                                    padding: '6px 14px'
                                                }}
                                                onClick={() => setShowRulesModal(true)}
                                            >
                                                <i className="bi bi-gear me-1"></i>
                                                Manage Rules
                                            </button>
                                            
                                            {/* Helper text */}
                                            {enabledRulesCount === 0 && (
                                                <div 
                                                    className="text-center text-muted mt-2" 
                                                    style={{ fontSize: '9px', lineHeight: 1.3, fontStyle: 'italic' }}
                                                >
                                                    Create rules to exclude cases with specific codes from acceptability calculations
                                                </div>
                                            )}
                                        </>
                                    )}
                                </div>
                            )}
                        </div>
                    </>
                )}
            </div>

            {/* Save Configuration Modal */}
            <SaveConfigModal
                show={showSaveModal}
                onHide={() => setShowSaveModal(false)}
                onSave={handleSaveConfig}
                currentStateSummary={currentStateSummary}
                isSaving={isSaving}
            />
            
            {/* Exclusion Rules Modal */}
            <ExclusionRulesModal
                show={showRulesModal}
                onHide={() => setShowRulesModal(false)}
                ruleId={ruleId}
                rules={rulesWithLocalState}
                onToggle={handleToggleRule}
                onRulesChange={refetchRules}
            />

            {children}
        </TileWrapper>
    );
});

export default KaleidoscopeTile;

