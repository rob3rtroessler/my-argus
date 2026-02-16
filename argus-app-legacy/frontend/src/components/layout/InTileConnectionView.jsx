import React from 'react';
import { Form } from 'react-bootstrap';
import { useCaseFilters } from '@/modules/coding-quality/context/CaseFilterContext';
import { GLOBAL_TILE_CAPABILITIES } from '@/constants/globalTileRegistry';

const InTileConnectionView = ({ tileId, tileType, onBack }) => {
    const { connections, updateConnections, registeredTiles } = useCaseFilters();
    const myCapabilities = GLOBAL_TILE_CAPABILITIES[tileType];
    const currentUpstream = connections[tileId] || [];

    // Get potential sources from registered tiles that can publish
    const potentialSources = Object.entries(registeredTiles || {})
        .filter(([id, info]) => {
            // Don't show self
            if (id === tileId) return false;
            // Only show tiles that can publish
            const cap = GLOBAL_TILE_CAPABILITIES[info.type];
            return cap?.canPublish;
        })
        .map(([id, info]) => ({
            id,
            label: info.title || id,
            type: info.type
        }));

    // Use registered tiles only - no more hardcoded fallback
    const sources = potentialSources;

    const handleToggle = (sourceId) => {
        const isConnected = currentUpstream.includes(sourceId);
        let newUpstream;
        if (isConnected) {
            newUpstream = currentUpstream.filter(id => id !== sourceId);
        } else {
            newUpstream = [...currentUpstream, sourceId];
        }
        updateConnections(tileId, newUpstream);
    };

    return (
        <div className="h-100 d-flex flex-column bg-white p-3">
            <div className="d-flex align-items-center mb-3 pb-2 border-bottom">
                <button className="btn btn-sm btn-light me-2" onClick={onBack}>
                    <i className="bi bi-arrow-left"></i>
                </button>
                <h6 className="m-0 fw-bold text-primary">
                    <i className="bi bi-diagram-2 me-2"></i> Connections
                </h6>
            </div>

            {!myCapabilities?.canSubscribe ? (
                <div className="alert alert-warning small">
                    This tile is a Source (Start of Chain). It generates data and cannot accept incoming connections.
                </div>
            ) : (
                <div className="flex-grow-1 overflow-auto">
                    <p className="small text-muted mb-3">
                        Toggle switches to connect upstream tiles that feed data into this tile.
                    </p>
                    
                    {/* Show current connections */}
                    {currentUpstream.length > 0 && (
                        <div className="mb-3">
                            <div className="small text-muted mb-2 fw-semibold">
                                <i className="bi bi-arrow-down-circle text-success me-1"></i>
                                Currently receiving from:
                            </div>
                            <div className="d-flex flex-wrap gap-1 mb-2">
                                {currentUpstream.map(upId => (
                                    <span key={upId} className="badge bg-success">
                                        {sources.find(s => s.id === upId)?.label || upId}
                                    </span>
                                ))}
                            </div>
                        </div>
                    )}
                    
                    <Form>
                        <div className="small text-muted mb-2 fw-semibold">Available Sources:</div>
                        {sources.length === 0 && (
                            <div className="text-muted small fst-italic">
                                No source tiles available on this page.
                            </div>
                        )}
                        {sources
                            .filter(source => source.id !== tileId)
                            .map(source => {
                                const sourceCap = GLOBAL_TILE_CAPABILITIES[source.type];
                                if (!sourceCap?.canPublish) return null;

                                const isConnected = currentUpstream.includes(source.id);

                                return (
                                    <div key={source.id} className={`card mb-2 border ${isConnected ? 'border-success bg-success bg-opacity-10' : ''}`}>
                                        <div className="card-body p-2 d-flex align-items-center justify-content-between">
                                            <div className="d-flex align-items-center gap-2 overflow-hidden">
                                                <i className={`bi ${sourceCap?.icon || 'bi-box'} text-muted`}></i>
                                                <span className="text-truncate fw-medium small">{source.label}</span>
                                            </div>
                                            <Form.Check 
                                                type="switch"
                                                id={`conn-${source.id}`}
                                                checked={isConnected}
                                                onChange={() => handleToggle(source.id)}
                                                className="ms-2"
                                            />
                                        </div>
                                    </div>
                                );
                            })}
                    </Form>
                </div>
            )}
        </div>
    );
};

export default InTileConnectionView;
