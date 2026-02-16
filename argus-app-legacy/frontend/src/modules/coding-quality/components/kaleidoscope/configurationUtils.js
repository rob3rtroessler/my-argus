/**
 * Configuration Utilities for Kaleidoscope
 * 
 * Functions to capture, apply, and manage configurations.
 */

/**
 * Generate a unique ID for new configurations
 */
export const generateConfigId = () => {
    return `config-${Date.now().toString(36)}-${Math.random().toString(36).substr(2, 9)}`;
};

/**
 * Capture the current dashboard state into a configuration object
 * 
 * @param {Object} params
 * @param {string} params.ruleId - Current rule ID
 * @param {Array} params.tiles - Current tiles array from state
 * @param {Object} params.layouts - Current layouts object (keyed by breakpoint)
 * @param {Object} params.connections - Current connections object
 * @param {Object} params.tileStates - Map of tileId -> { settings, filters, selection }
 * @returns {Object} Complete configuration object
 */
export const captureConfiguration = ({
    ruleId,
    tiles,
    layouts,
    connections,
    tileStates = {}
}) => {
    console.group('📸 Capturing Configuration');
    
    const config = {
        id: generateConfigId(),
        name: '',  // User fills this in
        question: '',
        description: '',
        version: 1,
        isDefault: false,
        createdAt: new Date().toISOString(),
        updatedAt: new Date().toISOString(),

        global: {
            ruleId: ruleId || null
        },

        tiles: tiles.map(tile => {
            // Get layout for this tile from each breakpoint
            const tileLayout = {};
            Object.keys(layouts).forEach(bp => {
                const layoutItem = layouts[bp]?.find(l => l.i === tile.id);
                if (layoutItem) {
                    tileLayout[bp] = {
                        x: layoutItem.x,
                        y: layoutItem.y,
                        w: layoutItem.w,
                        h: layoutItem.h,
                        ...(layoutItem.minW && { minW: layoutItem.minW }),
                        ...(layoutItem.minH && { minH: layoutItem.minH })
                    };
                }
            });

            // Get tile-specific state
            const tileState = tileStates[tile.id] || {};

            const capturedTile = {
                id: tile.id,
                type: tile.type,
                title: tile.title,
                layout: tileLayout,
                settings: tileState.settings || tile.config || {},
                filters: tileState.filters || [],
                selection: tileState.selection || null
            };

            console.log(`  Tile: ${tile.id}`, capturedTile);
            return capturedTile;
        }),

        connections: { ...connections }
    };

    console.log('📋 Full captured config:', config);
    console.groupEnd();

    return config;
};

/**
 * Apply a configuration to the dashboard
 * 
 * @param {Object} config - Configuration to apply
 * @param {Object} callbacks - Callbacks to update dashboard state
 * @param {Function} callbacks.setRuleId - Set the rule ID (via URL params)
 * @param {Function} callbacks.setTiles - Set the tiles array
 * @param {Function} callbacks.setLayouts - Set the layouts object
 * @param {Function} callbacks.updateConnections - Update connections for a subscriber
 * @param {Function} callbacks.clearAllFilters - Clear all filters
 * @param {Function} callbacks.applyTileState - Apply settings/filters/selection to a tile
 */
export const applyConfiguration = (config, callbacks) => {
    const {
        setRuleId,
        setTiles,
        setLayouts,
        updateConnections,
        clearAllFilters,
        applyTileState
    } = callbacks;

    console.group(`🔮 Applying Configuration: "${config.name}"`);
    console.log('📋 Full config:', config);

    // 1. Set rule ID if specified and callback provided
    if (config.global?.ruleId && setRuleId) {
        console.log('📌 Setting rule ID:', config.global.ruleId);
        setRuleId(config.global.ruleId);
    }

    // 2. Clear all existing filters
    if (clearAllFilters) {
        console.log('🧹 Clearing all filters');
        clearAllFilters();
    }

    // 3. Set tiles (with selection data included)
    // Use a configVersion timestamp so tiles know to reset their state
    const configVersion = Date.now();
    if (setTiles && config.tiles) {
        console.log('🧱 Setting tiles:', config.tiles.length, 'with configVersion:', configVersion);
        const newTiles = config.tiles.map(t => ({
            id: t.id,
            type: t.type,
            title: t.title,
            config: t.settings,  // Pass settings as config prop
            selection: t.selection || null,  // Pass selection for initial state (explicit null)
            _configVersion: configVersion  // Forces tiles to reset on config load
        }));
        setTiles(newTiles);
    }

    // 4. Set layouts
    if (setLayouts && config.tiles) {
        console.log('📐 Setting layouts');
        const newLayouts = {};
        
        // Get all breakpoints from the first tile that has layouts
        const breakpoints = Object.keys(config.tiles[0]?.layout || { lg: {}, md: {} });
        
        breakpoints.forEach(bp => {
            newLayouts[bp] = config.tiles
                .filter(t => t.layout && t.layout[bp])
                .map(t => ({
                    i: t.id,
                    x: t.layout[bp].x,
                    y: t.layout[bp].y,
                    w: t.layout[bp].w,
                    h: t.layout[bp].h,
                    ...(t.layout[bp].minW && { minW: t.layout[bp].minW }),
                    ...(t.layout[bp].minH && { minH: t.layout[bp].minH })
                }));
            console.log(`  ${bp}:`, newLayouts[bp].length, 'items');
        });
        
        setLayouts(newLayouts);
    }

    // 5. Set connections - DELAYED to allow tiles to mount first
    if (updateConnections && config.connections) {
        console.log('🔗 Setting connections (delayed 100ms for tile mount)');
        
        // Use setTimeout to delay connection updates until after React renders tiles
        setTimeout(() => {
            console.log('🔗 Now applying connections...');
            Object.entries(config.connections).forEach(([subscriberId, publisherIds]) => {
                console.log(`  ${subscriberId} ← [${publisherIds.join(', ')}]`);
                updateConnections(subscriberId, publisherIds);
            });
            console.log('✅ Connections applied');
        }, 100);
    }

    // 6. Apply per-tile states (settings, filters, selection) - Also delayed
    if (applyTileState && config.tiles) {
        setTimeout(() => {
            console.log('⚙️ Applying tile states');
            config.tiles.forEach(tileConfig => {
                if (tileConfig.settings || tileConfig.filters?.length > 0 || tileConfig.selection) {
                    console.log(`  ${tileConfig.id}:`, {
                        settings: Object.keys(tileConfig.settings || {}).length,
                        filters: tileConfig.filters?.length || 0,
                        selection: tileConfig.selection ? 'yes' : 'no'
                    });
                    applyTileState(tileConfig.id, {
                        settings: tileConfig.settings,
                        filters: tileConfig.filters,
                        selection: tileConfig.selection
                    });
                }
            });
        }, 100);
    }

    console.log('✅ Configuration applied (connections pending)');
    console.groupEnd();
};

/**
 * Validate a configuration object
 * 
 * @param {Object} config - Configuration to validate
 * @returns {{ valid: boolean, errors: string[] }}
 */
export const validateConfiguration = (config) => {
    const errors = [];

    if (!config.id) errors.push('Missing id');
    if (!config.name) errors.push('Missing name');
    if (!config.tiles || !Array.isArray(config.tiles)) errors.push('Missing or invalid tiles array');
    if (!config.connections) errors.push('Missing connections object');

    // Validate each tile
    config.tiles?.forEach((tile, idx) => {
        if (!tile.id) errors.push(`Tile ${idx}: missing id`);
        if (!tile.type) errors.push(`Tile ${idx}: missing type`);
        if (!tile.layout) errors.push(`Tile ${idx}: missing layout`);
    });

    // Validate connections reference existing tiles
    const tileIds = new Set(config.tiles?.map(t => t.id) || []);
    Object.entries(config.connections || {}).forEach(([sub, pubs]) => {
        if (!tileIds.has(sub)) {
            errors.push(`Connection subscriber "${sub}" is not a valid tile`);
        }
        pubs.forEach(pub => {
            if (!tileIds.has(pub)) {
                errors.push(`Connection publisher "${pub}" is not a valid tile`);
            }
        });
    });

    return {
        valid: errors.length === 0,
        errors
    };
};

/**
 * Merge a partial configuration update into an existing configuration
 * Useful for updating just tile settings without replacing everything
 * 
 * @param {Object} existing - Existing configuration
 * @param {Object} partial - Partial updates
 * @returns {Object} Merged configuration
 */
export const mergeConfiguration = (existing, partial) => {
    const merged = {
        ...existing,
        ...partial,
        updatedAt: new Date().toISOString()
    };

    // Deep merge tiles if both exist
    if (existing.tiles && partial.tiles) {
        const existingTileMap = new Map(existing.tiles.map(t => [t.id, t]));
        
        merged.tiles = partial.tiles.map(partialTile => {
            const existingTile = existingTileMap.get(partialTile.id);
            if (existingTile) {
                return {
                    ...existingTile,
                    ...partialTile,
                    settings: { ...existingTile.settings, ...partialTile.settings },
                    layout: { ...existingTile.layout, ...partialTile.layout }
                };
            }
            return partialTile;
        });
    }

    // Merge connections
    if (existing.connections && partial.connections) {
        merged.connections = {
            ...existing.connections,
            ...partial.connections
        };
    }

    return merged;
};

export default {
    generateConfigId,
    captureConfiguration,
    applyConfiguration,
    validateConfiguration,
    mergeConfiguration
};

